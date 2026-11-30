#!/usr/bin/env python3
"""Clean synthetic bike trips and aggregate valid trips by origin and hour."""

import argparse

from pyspark.sql import SparkSession, functions as F


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Input CSV path (for example s3a://bucket/raw/trips.csv)")
    parser.add_argument("--output", required=True, help="Output directory (for example s3a://bucket/processed/hourly)")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("bike-trip-hourly-demand").getOrCreate()
    trips = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(args.input)
        .select(
            F.col("trip_id"),
            F.to_timestamp("started_at").alias("started_at"),
            F.trim("origin_station").alias("origin_station"),
            F.trim("destination_station").alias("destination_station"),
            F.col("duration_seconds").cast("integer").alias("duration_seconds"),
        )
    )
    valid = trips.where(
        F.col("started_at").isNotNull()
        & F.col("origin_station").isNotNull()
        & (F.col("origin_station") != "")
        & F.col("destination_station").isNotNull()
        & (F.col("destination_station") != "")
        & F.col("duration_seconds").between(1, 7200)
    )
    rejected = trips.count() - valid.count()
    result = (
        valid.withColumn("hour", F.hour("started_at"))
        .groupBy("origin_station", "hour")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.avg("duration_seconds"), 2).alias("avg_duration_seconds"),
        )
        .orderBy("origin_station", "hour")
    )

    result.write.mode("overwrite").option("header", True).csv(args.output)
    print(f"Input rows: {trips.count()}")
    print(f"Rejected rows: {rejected}")
    print(f"Valid rows: {trips.count() - rejected}")
    print(f"Hourly station aggregates written to: {args.output}")
    spark.stop()


if __name__ == "__main__":
    main()
