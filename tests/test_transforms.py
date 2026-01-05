from __future__ import annotations

from pyspark.sql import functions as F

from src.spark_session import get_spark
from src.utils import add_trip_features


def test_add_trip_features_creates_expected_columns():
    spark = get_spark("test")
    df = spark.createDataFrame(
        [
            ("2023-07-01 10:00:00", "2023-07-01 10:10:00", 2.0),
        ],
        ["pickup_ts", "dropoff_ts", "trip_distance"],
    )
    out = add_trip_features(df)
    cols = set(out.columns)
    assert "pickup_date" in cols
    assert "pickup_hour" in cols
    assert "trip_time_min" in cols
    # trip_time_min should be ~10
    val = out.select(F.round("trip_time_min", 0).alias("m")).collect()[0]["m"]
    assert val == 10.0
    spark.stop()
