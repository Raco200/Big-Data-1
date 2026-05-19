import time
import csv
from io import StringIO
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("analysis_33_core").getOrCreate()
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

def rank_records_by_dep_delay(origin, records):
    sorted_records = sorted(records, key=lambda r: (float("inf") if r[3] is None else r[3], r[0]))
    for rank, record in enumerate(sorted_records, start=1):
        yield (
            origin,
            record[0],
            record[1],
            record[2],
            record[3],
            record[4],
            record[5],
            record[6],
            rank
        )

def run_analysis(input_path, output_path, label):
    start_time = time.time()
    delete_output_if_exists(output_path)

    lines = sc.textFile(input_path)
    header = lines.first()
    header_cols = next(csv.reader(StringIO(header)))
    col_index = {name: idx for idx, name in enumerate(header_cols)}

    required = ["origin", "op_unique_carrier", "dep_delay", "arr_delay", "cancelled"]
    for c in required:
        if c not in col_index:
            raise ValueError(f"Missing column: {c}")

    max_idx = max(col_index[c] for c in required)

    rows = lines.filter(lambda line: line != header).map(parse_csv_line)
    rows = rows.filter(lambda r: len(r) > max_idx)

    parsed = rows.map(lambda r: (
        r[col_index["origin"]],
        r[col_index["op_unique_carrier"]],
        safe_float(r[col_index["dep_delay"]]),
        safe_float(r[col_index["arr_delay"]]),
        safe_int(r[col_index["cancelled"]])
    )).filter(lambda x: x[0] and x[1])

    company_stats = parsed.map(lambda x: (
        (x[0], x[1]),
        (
            1,
            x[2] if x[2] is not None else 0.0,
            1 if x[2] is not None else 0,
            x[3] if x[3] is not None else 0.0,
            1 if x[3] is not None else 0,
            x[4]
        )
    )).reduceByKey(lambda a, b: (
        a[0] + b[0],
        a[1] + b[1],
        a[2] + b[2],
        a[3] + b[3],
        a[4] + b[4],
        a[5] + b[5]
    ))

    company_by_origin = company_stats.map(lambda x: (
        x[0][0],
        (
            x[0][1],
            x[1][0],
            x[1][1] / x[1][2] if x[1][2] > 0 else None,
            x[1][3] / x[1][4] if x[1][4] > 0 else None,
            x[1][5] / x[1][0] if x[1][0] > 0 else 0.0
        )
    ))

    airport_avg = parsed.map(lambda x: (
        x[0],
        (1, x[2] if x[2] is not None else 0.0, 1 if x[2] is not None else 0)
    )).reduceByKey(lambda a, b: (
        a[0] + b[0],
        a[1] + b[1],
        a[2] + b[2]
    )).mapValues(lambda t: t[1] / t[2] if t[2] > 0 else None)

    joined = company_by_origin.join(airport_avg)

    per_origin = joined.map(lambda x: (
        x[0],
        (
            x[1][0][0],
            x[1][0][1],
            x[1][0][2],
            x[1][0][3],
            x[1][0][4],
            x[1][1],
            x[1][0][2] - x[1][1] if x[1][0][2] is not None and x[1][1] is not None else None
        )
    ))

    ranked = per_origin.groupByKey().flatMap(lambda kv: rank_records_by_dep_delay(kv[0], list(kv[1])))

    formatted = ranked.map(lambda x:
        f"{x[0]},{x[1]},{x[2]},{x[3]},{x[4] if x[4] is not None else ''},{x[5] if x[5] is not None else ''},{x[6] if x[6] is not None else ''},{x[7] if x[7] is not None else ''},{x[8]}"
    )

    header_rdd = sc.parallelize([
        "origin,op_unique_carrier,num_flights,avg_dep_delay,avg_arr_delay,cancellation_rate,airport_avg_dep_delay,dep_delay_diff_vs_airport,rank_in_airport"
    ])

    output = header_rdd.union(formatted)
    output.saveAsTextFile(output_path)

    times[label] = time.time() - start_time

run_analysis("/opt/spark-data/flight_2024.csv", "/opt/spark-data-core/output_33_full", "FULL")
run_analysis("/opt/spark-data/flight_2024_half.csv", "/opt/spark-data-core/output_33_half", "HALF")
run_analysis("/opt/spark-data/flight_2024_quarter.csv", "/opt/spark-data-core/output_33_quarter", "QUARTER")

print("===================================", flush=True)
print("TEMPI FINALI DI ESECUZIONE 3.3 CORE", flush=True)
print("===================================", flush=True)
for label, elapsed in times.items():
    print(f"{label}: {elapsed:.2f} seconds", flush=True)
print("===================================", flush=True)

spark.stop()