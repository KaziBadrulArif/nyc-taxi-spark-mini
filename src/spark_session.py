from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(app_name: str = "nyc-taxi-mini") -> SparkSession:
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    return spark
