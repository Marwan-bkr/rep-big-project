# -*- coding: utf-8 -*-
"""
Export clean, human-readable CSV results from the processed silver layer.

Reads the cleaned Parquet and writes:
  * data/gold/top_notes_ranking      -- most frequent note across layers
  * data/gold/gender_distribution    -- count of perfumes by gender

These small CSVs are the independent, hand-verifiable results cited in REPORT.md.
Run it on the cluster with the same S3A session config as the pipeline.
"""

import argparse
import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from session import build_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("export_results")

LAYER_COLUMNS = ["top_notes", "middle_notes", "base_notes"]


def main() -> None:
    p = argparse.ArgumentParser(description="Export readable CSV results")
    p.add_argument("--in", dest="in_path", default="s3a://BUCKET/data/silver/stage2/parquet")
    p.add_argument("--out", dest="out_dir", default="gold")
    args = p.parse_args()
    args.in_path = args.in_path.replace("s3://", "s3a://", 1) if args.in_path.startswith("s3://") else args.in_path

    spark = build_spark("perfume-export")
    spark.sparkContext.setLogLevel("ERROR")
    clean = spark.read.parquet(args.in_path)

    # 1. note ranking
    parts = [
        clean.select(F.explode(F.col(c)).alias("n")).select("n")
        for c in LAYER_COLUMNS
    ]
    notes = parts[0].unionByName(parts[1]).unionByName(parts[2])
    rank = (
        notes.groupBy("n").agg(F.count("*").alias("occurrences"))
        .orderBy(F.desc("occurrences"))
    )
    rank.coalesce(1).write.mode("overwrite").option("header", True) \
        .csv(args.out_dir + "/top_notes_ranking")
    logger.info("wrote %s/top_notes_ranking", args.out_dir)

    # 2. gender distribution
    gender = clean.groupBy("gender").agg(F.count("*").alias("nb")).orderBy(F.desc("nb"))
    gender.coalesce(1).write.mode("overwrite").option("header", True) \
        .csv(args.out_dir + "/gender_distribution")
    logger.info("wrote %s/gender_distribution", args.out_dir)

    logger.info("total perfumes: %d", clean.count())
    spark.stop()


if __name__ == "__main__":
    main()
