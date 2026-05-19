import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, min, max, avg, sum, when, collect_set, concat_ws, sort_array

spark = SparkSession.builder.appName("analysis_31_all").getOrCreate()

times = {}

def run_analysis(input_path, output_path, label):
    start_time = time.time()

    df = spark.read.csv(input_path, header=True, inferSchema=True)

    df_31 = df.select(
        "op_unique_carrier",
        "origin",
        "dest",
        "month",
        "arr_delay",
        "cancelled"
    ).where(
        col("op_unique_carrier").isNotNull() &
        col("origin").isNotNull() &
        col("dest").isNotNull() &
        col("month").isNotNull() &
        col("cancelled").isNotNull()
    )

    res = df_31.groupBy("op_unique_carrier", "origin", "dest").agg(
        count("*").alias("num_flights"),
        min("arr_delay").alias("min_arr_delay"),
        max("arr_delay").alias("max_arr_delay"),
        avg("arr_delay").alias("avg_arr_delay"),
        (sum(when(col("cancelled") == 1, 1).otherwise(0)) / count("*")).alias("cancellation_rate"),
        concat_ws(",", sort_array(collect_set(col("month").cast("string")))).alias("active_months")
    )

    res.write.mode("overwrite").option("header", True).csv(output_path)

    end_time = time.time()
    times[label] = end_time - start_time

run_analysis("/opt/spark-data/flight_2024.csv", "/opt/spark-data/output_local_31_full", "FULL")
run_analysis("/opt/spark-data/flight_2024_half.csv", "/opt/spark-data/output_local_31_half", "HALF")
run_analysis("/opt/spark-data/flight_2024_quarter.csv", "/opt/spark-data/output_local_31_quarter", "QUARTER")

print("===================================", flush=True)
print("TEMPI FINALI DI ESECUZIONE", flush=True)
print("===================================", flush=True)
for label, elapsed in times.items():
    print(f"{label}: {elapsed:.2f} seconds", flush=True)
print("===================================", flush=True)

spark.stop()