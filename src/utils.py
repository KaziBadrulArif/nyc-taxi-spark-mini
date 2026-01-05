from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def with_standard_columns(df: DataFrame) -> DataFrame:
    """Normalize a few common TLC column names across years (defensive)."""
    cols = set(df.columns)

    
    # Datetimes: yellow uses tpep_pickup_datetime / tpep_dropoff_datetime
    if "tpep_pickup_datetime" in cols:
        df = df.withColumn("pickup_ts", F.to_timestamp("tpep_pickup_datetime"))
    elif "pickup_datetime" in cols:
        df = df.withColumn("pickup_ts", F.to_timestamp("pickup_datetime"))

    if "tpep_dropoff_datetime" in cols:
        df = df.withColumn("dropoff_ts", F.to_timestamp("tpep_dropoff_datetime"))
    elif "dropoff_datetime" in cols:
        df = df.withColumn("dropoff_ts", F.to_timestamp("dropoff_datetime"))

    # Total amount column name is stable, but guard anyway
    if "total_amount" not in cols and "total" in cols:
        df = df.withColumnRenamed("total", "total_amount")

    return df


def add_trip_features(df: DataFrame) -> DataFrame:
    df = df.withColumn("pickup_date", F.to_date("pickup_ts"))
    df = df.withColumn("pickup_hour", F.hour("pickup_ts"))

    # Trip duration in minutes
    df = df.withColumn(
        "trip_time_min",
        (F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long")) / 60.0,
    )

    # Avoid division by zero
    df = df.withColumn(
        "speed_mph",
        F.when(F.col("trip_time_min") > 0, (F.col("trip_distance") / (F.col("trip_time_min") / 60.0))).otherwise(None),
    )

    # Simple flags
    df = df.withColumn("is_airport_trip", F.col("RatecodeID").isin([2, 3]))
    return df


def basic_quality_filters(df: DataFrame) -> DataFrame:
    """Keep plausible trips (still 'mini' — not overly strict)."""
    return (
        df.filter(F.col("pickup_ts").isNotNull())
        .filter(F.col("dropoff_ts").isNotNull())
        .filter(F.col("pickup_ts") < F.col("dropoff_ts"))
        .filter(F.col("trip_distance") > 0)
        .filter(F.col("total_amount") > 0)
        .filter((F.col("passenger_count").isNull()) | (F.col("passenger_count") >= 0))
    )
