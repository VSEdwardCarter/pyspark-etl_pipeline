from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("pypipe-inspect-gold")
    .master("local[*]")
    .getOrCreate()
)

df = spark.read.parquet("data/processed/events_gold")

print("=== schema ===")
df.printSchema()

print("=== sample ===")
df.show(20, truncate=False)

print("=== count ===")
print(df.count())

spark.stop()
