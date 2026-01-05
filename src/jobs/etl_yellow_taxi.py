from __future__ import annotations

import argparse
import os

from pyspark.sql import functions as F

from src.spark_session import get_spark
from src.utils import with_standard_columns, add_trip_features, basic_quality_filters


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="ETL: NYC TLC Yellow taxi (one month) -> silver parquet")
    p.add_argument("--month", required=True, help="YYYY-MM, e.g. 2023-07")
    p.add_argument("--raw-dir", default="data/raw")
    p.add_argument("--silver-dir", default="data/silver")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark("nyc-taxi-etl")

    trips_path = os.path.join(args.raw_dir, f"yellow_tripdata_{args.month}.parquet")
    zones_path = os.path.join(args.raw_dir, "taxi_zone_lookup.csv")

    trips = spark.read.parquet(trips_path)
    zones = (
        spark.read.option("header", True).option("inferSchema", True).csv(zones_path)
        .select(
            F.col("LocationID").cast("int").alias("LocationID"),
            F.col("Borough").alias("Borough"),
            F.col("Zone").alias("Zone"),
            F.col("service_zone").alias("service_zone"),
        )
    )

    trips = with_standard_columns(trips)
    trips = add_trip_features(trips)

    # Join pickup zone
    pu = zones.select(
        F.col("LocationID").alias("PULocationID"),
        F.col("Borough").alias("pickup_borough"),
        F.col("Zone").alias("pickup_zone"),
        F.col("service_zone").alias("pickup_service_zone"),
    )
    do = zones.select(
        F.col("LocationID").alias("DOLocationID"),
        F.col("Borough").alias("dropoff_borough"),
        F.col("Zone").alias("dropoff_zone"),
        F.col("service_zone").alias("dropoff_service_zone"),
    )

    # If columns are missing in older months, fail loudly with a helpful message
    needed = {"PULocationID", "DOLocationID", "trip_distance", "total_amount", "pickup_ts", "dropoff_ts"}
    missing = sorted(list(needed - set(trips.columns)))
    if missing:
        raise ValueError(f"Missing required columns in input parquet: {missing}")

    trips = trips.join(pu, on="PULocationID", how="left").join(do, on="DOLocationID", how="left")

    # Basic quality filters (silver)
    trips_silver = basic_quality_filters(trips)

    out_path = os.path.join(args.silver_dir, "yellow_trips")
    (
        trips_silver.repartition("pickup_date")
        .write.mode("overwrite")
        .partitionBy("pickup_date")
        .parquet(out_path)
    )

    print(f"✅ Silver written to: {out_path}")
    spark.stop()


if __name__ == "__main__":
    main()
