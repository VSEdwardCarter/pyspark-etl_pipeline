from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("pypipe-inspect-raw")
    .master("local[*]")
    .getOrCreate()
)

df = spark.read.parquet("data/raw/events")

print("=== schema ===")
df.printSchema()

print("=== sample rows ===")
df.show(5, truncate=False)

print("=== row count ===")
print(df.count())

spark.stop()
