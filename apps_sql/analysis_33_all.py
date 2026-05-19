import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, sum, when, rank
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("analysis_33_all").getOrCreate()

times = {}

def run_analysis(input_path, output_path, label):
    start_time = time.time()

    df = spark.read.csv(input_path, header=True, inferSchema=True)

    df_33 = df.select(
        "origin",
        "op_unique_carrier",
        "dep_delay",
        "arr_delay",
        "cancelled"
    ).where(
        col("origin").isNotNull() &
        col("op_unique_carrier").isNotNull() &
        col("cancelled").isNotNull()
    )

    company_airport = df_33.groupBy("origin", "op_unique_carrier").agg(
        count("*").alias("num_flights"),
        avg("dep_delay").alias("avg_dep_delay"),
        avg("arr_delay").alias("avg_arr_delay"),
        (sum(when(col("cancelled") == 1, 1).otherwise(0)) / count("*")).alias("cancellation_rate")
    )

    airport_avg = df_33.groupBy("origin").agg(
        avg("dep_delay").alias("airport_avg_dep_delay")
    )

    result = company_airport.join(airport_avg, on="origin", how="inner") \
        .withColumn(
            "dep_delay_diff_vs_airport",
            col("avg_dep_delay") - col("airport_avg_dep_delay")
        )

    ranking_window = Window.partitionBy("origin").orderBy(col("avg_dep_delay").asc())

    result = result.withColumn(
        "rank_in_airport",
        rank().over(ranking_window)
    )

    result.write.mode("overwrite").option("header", True).csv(output_path)

    end_time = time.time()
    times[label] = end_time - start_time

run_analysis("/opt/spark-data/flight_2024.csv", "/opt/spark-data/output_33_full", "FULL")
run_analysis("/opt/spark-data/flight_2024_half.csv", "/opt/spark-data/output_33_half", "HALF")
run_analysis("/opt/spark-data/flight_2024_quarter.csv", "/opt/spark-data/output_33_quarter", "QUARTER")

print("===================================", flush=True)
print("TEMPI FINALI DI ESECUZIONE 3.3", flush=True)
print("===================================", flush=True)
for label, elapsed in times.items():
    print(f"{label}: {elapsed:.2f} seconds", flush=True)
print("===================================", flush=True)

spark.stop()