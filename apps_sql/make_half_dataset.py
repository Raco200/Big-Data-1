from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("make_reduced_datasets").getOrCreate()

df = spark.read.csv("/opt/spark-data/flight_2024.csv", header=True, inferSchema=True)

total_count = df.count()
half_count = total_count // 2
quarter_count = total_count // 4

df_half = df.limit(half_count)
df_quarter = df.limit(quarter_count)

df_half.coalesce(1).write.mode("overwrite").option("header", True).csv("/opt/spark-data/flight_2024_half")
df_quarter.coalesce(1).write.mode("overwrite").option("header", True).csv("/opt/spark-data/flight_2024_quarter")

print(f"Totale record iniziali: {total_count}")
print(f"Record metà dataset: {half_count}")
print(f"Record un quarto dataset: {quarter_count}")

spark.stop()