from __future__ import annotations

import argparse
import os

from pyspark.sql import functions as F

from src.spark_session import get_spark


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Analytics: silver -> gold marts + small CSV outputs")
    p.add_argument("--silver-dir", default="data/silver")
    p.add_argument("--gold-dir", default="data/gold")
    p.add_argument("--outputs-dir", default="outputs")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark("nyc-taxi-analytics")

    silver_path = os.path.join(args.silver_dir, "yellow_trips")
    df = spark.read.parquet(silver_path)

    # Daily metrics by pickup borough
    daily = (
        df.groupBy("pickup_date", "pickup_borough")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("trip_distance"), 3).alias("avg_distance"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("tip_amount"), 2).alias("avg_tip"),
            F.round(F.avg("total_amount"), 2).alias("avg_total"),
        )
        .orderBy("pickup_date", F.desc("trips"))
    )

    # Top pickup zones (overall)
    top_zones = (
        df.groupBy("pickup_borough", "pickup_zone")
        .agg(F.count("*").alias("trips"), F.round(F.avg("total_amount"), 2).alias("avg_total"))
        .orderBy(F.desc("trips"))
        .limit(50)
    )

    # Write gold parquet marts
    daily_out = os.path.join(args.gold_dir, "daily_metrics")
    zones_out = os.path.join(args.gold_dir, "top_pickup_zones")

    daily.write.mode("overwrite").parquet(daily_out)
    top_zones.write.mode("overwrite").parquet(zones_out)

    # Write small CSVs for screenshots
    os.makedirs(args.outputs_dir, exist_ok=True)
    daily.toPandas().to_csv(os.path.join(args.outputs_dir, "daily_metrics.csv"), index=False)
    top_zones.toPandas().to_csv(os.path.join(args.outputs_dir, "top_pickup_zones.csv"), index=False)

    print(f"✅ Gold marts written to: {args.gold_dir}")
    print(f"✅ CSV outputs written to: {args.outputs_dir}")
    spark.stop()


if __name__ == "__main__":
    main()
