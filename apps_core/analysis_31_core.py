import time
import csv
from io import StringIO
from pyspark.sql import SparkSession


spark = SparkSession.builder.appName("analysis_31_core").getOrCreate()
sc = spark.sparkContext

times = {}


def parse_csv_line(line):
    try:
        return next(csv.reader(StringIO(line)))
    except:
        return []


def safe_float(x):
    try:
        if x is None or x == "":
            return None
        return float(x)
    except:
        return None


def safe_int(x):
    try:
        if x is None or x == "":
            return 0
        return int(float(x))
    except:
        return 0


def delete_output_if_exists(path):
    fs = sc._jvm.org.apache.hadoop.fs.FileSystem.get(sc._jsc.hadoopConfiguration())
    output_path = sc._jvm.org.apache.hadoop.fs.Path(path)
    if fs.exists(output_path):
        fs.delete(output_path, True)


def run_analysis(input_path, output_path, label):
    start_time = time.time()

    delete_output_if_exists(output_path)

    lines = sc.textFile(input_path)
    header = lines.first()

    header_cols = next(csv.reader(StringIO(header)))
    col_index = {name: idx for idx, name in enumerate(header_cols)}

    required = ["op_unique_carrier", "origin", "dest", "arr_delay", "cancelled", "month"]
    for c in required:
        if c not in col_index:
            raise ValueError(f"Missing column: {c}")

    rows = lines.filter(lambda line: line != header).map(parse_csv_line)
    rows = rows.filter(lambda r: len(r) > max(col_index.values()))

    parsed = rows.map(lambda r: (
        r[col_index["op_unique_carrier"]],
        r[col_index["origin"]],
        r[col_index["dest"]],
        safe_float(r[col_index["arr_delay"]]),
        safe_int(r[col_index["cancelled"]]),
        r[col_index["month"]]
    ))

    filtered = parsed.filter(lambda x:
        x[0] is not None and x[0] != "" and
        x[1] is not None and x[1] != "" and
        x[2] is not None and x[2] != ""
    )

    pair_rdd = filtered.map(lambda x: (
        (x[0], x[1], x[2]),
        (
            1,
            x[3] if x[3] is not None else 0.0,
            1 if x[3] is not None else 0,
            x[4],
            {str(x[5])} if x[5] is not None and str(x[5]).strip() != "" else set(),
            x[3] if x[3] is not None else float("inf"),
            x[3] if x[3] is not None else float("-inf")
        )
    ))

    reduced = pair_rdd.reduceByKey(lambda a, b: (
        a[0] + b[0],
        a[1] + b[1],
        a[2] + b[2],
        a[3] + b[3],
        a[4].union(b[4]),
        min(a[5], b[5]),
        max(a[6], b[6])
    ))

    result = reduced.map(lambda x: (
        x[0][0],
        x[0][1],
        x[0][2],
        x[1][0],
        None if x[1][5] == float("inf") else x[1][5],
        None if x[1][6] == float("-inf") else x[1][6],
        x[1][1] / x[1][2] if x[1][2] > 0 else None,
        x[1][3] / x[1][0] if x[1][0] > 0 else 0.0,
        ",".join(sorted([m for m in x[1][4] if str(m).isdigit()], key=lambda m: int(m)))
    ))

    formatted = result.map(lambda x:
        f"{x[0]},{x[1]},{x[2]},{x[3]},{x[4] if x[4] is not None else ''},{x[5] if x[5] is not None else ''},{x[6] if x[6] is not None else ''},{x[7]},{x[8]}"
    )

    header_rdd = sc.parallelize([
        "op_unique_carrier,origin,dest,num_flights,min_arr_delay,max_arr_delay,avg_arr_delay,cancellation_rate,active_months"
    ])

    output = header_rdd.union(formatted)
    output.saveAsTextFile(output_path)

    end_time = time.time()
    times[label] = end_time - start_time


run_analysis("/opt/spark-data/flight_2024.csv", "/opt/spark-data-core/output_31_full", "FULL")
run_analysis("/opt/spark-data/flight_2024_half.csv", "/opt/spark-data-core/output_31_half", "HALF")
run_analysis("/opt/spark-data/flight_2024_quarter.csv", "/opt/spark-data-core/output_31_quarter", "QUARTER")

print("===================================", flush=True)
print("TEMPI FINALI DI ESECUZIONE 3.1 CORE", flush=True)
print("===================================", flush=True)
for label, elapsed in times.items():
    print(f"{label}: {elapsed:.2f} seconds", flush=True)
print("===================================", flush=True)

spark.stop()