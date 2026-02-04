from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F


RAW_PATH = "data/raw/events"
OUT_PATH = "data/processed/events_gold"


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("pypipe-etl")
        .master("local[*]")
        # main fix: bigger JVM heap for local driver
        .config("spark.driver.memory", "6g")
        # avoid too many concurrent parquet writers in local mode
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.default.parallelism", "8")
        # optional: calmer logs
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


class ETLPipeline:
    def __init__(self):
        self.spark = build_spark()
        self.spark.sparkContext.setLogLevel("WARN")

    def extract(self) -> DataFrame:
        # EXTRACT: read raw parquet
        return self.spark.read.parquet(RAW_PATH)

    def transform(self, df: DataFrame) -> DataFrame:
        # TRANSFORM: add a few derived columns + a small aggregation
        enriched = (
            df
            .withColumn("amount_bucket", F.floor(F.col("amount") / F.lit(10)) * 10)  # 0,10,20,...
            .withColumn("event_hour", F.hour(F.current_timestamp()))  # simple demo
        )

        # "Gold" style: daily counts and spend by event_type, bucket
        gold = (
            enriched
            .groupBy("event_date", "event_type", "amount_bucket")
            .agg(
                F.count("*").alias("event_count"),
                F.round(F.sum("amount"), 2).alias("total_amount"),
                F.round(F.avg("amount"), 2).alias("avg_amount"),
            )
        )

        return gold

    def load(self, df: DataFrame) -> None:
        # LOAD: write partitioned parquet (easy downstream reads)
        (
            df
            .repartition("event_date")  # keep partitions aligned to partition column
            .write.mode("overwrite")
            .partitionBy("event_date")
            .parquet(OUT_PATH)
        )

    def run(self) -> None:
        df = self.extract()
        out = self.transform(df)
        self.load(out)


if __name__ == "__main__":
    ETLPipeline().run()
