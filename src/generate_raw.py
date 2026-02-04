from pyspark.sql import functions as F
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("pypipe-generate-raw")
    .master("local[*]")
    .getOrCreate()
)

N = 100_000  # intentionally small

df = (
    spark.range(N)
    .withColumnRenamed("id", "event_id")
    .withColumn("user_id", (F.col("event_id") % 10_000).cast("long"))
    .withColumn("amount", (F.rand(seed=42) * 100).cast("double"))
    .withColumn(
        "event_type",
        F.when((F.col("event_id") % 3) == 0, F.lit("click"))
         .when((F.col("event_id") % 3) == 1, F.lit("view"))
         .otherwise(F.lit("purchase"))
    )
    .withColumn("event_date", F.current_date())
)

df.write.mode("overwrite").parquet("data/raw/events")

print("Wrote raw data to data/raw/events")
spark.stop()
