# -*- coding: utf-8 -*-
"""
Example analytics job answering a crisp, hand-verifiable question.

Question (Phase 3 of the guided plan): "Of the three note layers, which
single note appears most often across all perfumes in the dataset?"

It outputs a small Parquet/CSV into the analytics prefix. The count of a
given note is trivially verifiable by hand on a few rows (see the report).
"""

import argparse
import logging

from pyspark.sql import functions as F

import os
import sys
# Make sibling modules importable regardless of how this script is launched.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from session import build_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("analytics")

LAYER_COLUMNS = ["top_notes", "middle_notes", "base_notes"]


def main() -> None:
    p = argparse.ArgumentParser(description="Perfume analytics (PySpark)")
    p.add_argument("--in", dest="in_path",
                   default="s3a://BUCKET/data/silver/stage2/parquet",
                   help="Cleaned Parquet directory (use s3a:// scheme).")
    p.add_argument("--out", dest="out_path",
                   default="s3a://BUCKET/data/gold/",
                   help="Output directory for the analytic result (use s3a:// scheme).")
    args = p.parse_args()
    # Normalize s3:// (aws CLI style) to s3a:// (Spark S3A scheme)
    args.in_path = args.in_path.replace("s3://", "s3a://", 1) if args.in_path.startswith("s3://") else args.in_path
    args.out_path = args.out_path.replace("s3://", "s3a://", 1) if args.out_path.startswith("s3://") else args.out_path

    spark = build_spark("perfume-analytics")

    clean = spark.read.parquet(args.in_path)

    # Explode every layer's note array into one long column
    note_frames = []
    for col in LAYER_COLUMNS:
        notes = (
            clean.select(F.explode(F.col(col)).alias("note"))
            .withColumn("layer", F.lit(col))
        )
        note_frames.append(notes)

    all_notes = note_frames[0].unionByName(note_frames[1]).unionByName(note_frames[2])

    ranking = (
        all_notes.groupBy("note")
        .agg(F.count("*").alias("occurrences"))
        .orderBy(F.desc("occurrences"))
    )

    ranking.show(20, truncate=False)
    ranking.write.mode("overwrite").parquet(os.path.join(args.out_path, "note_ranking"))

    logger.info("Analytics output written to %s", os.path.join(args.out_path, "note_ranking"))
    spark.stop()


if __name__ == "__main__":
    main()
