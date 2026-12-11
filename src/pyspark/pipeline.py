# -*- coding: utf-8 -*-
"""
End-to-end PySpark pipeline: S3 raw CSV -> cleaned Parquet.

Run on Onyxia:

    python src/pyspark/pipeline.py \
        --raw s3a://user-.../data/silver/stage1/perfume_metadata_normalized \
        --out s3a://user-.../data/silver/stage2/parquet

Or via spark-submit:

    spark-submit src/pyspark/pipeline.py \
        --master local[*] \
        --raw ... --out ...

IMPORTANT: Spark's S3A connector only understands the ``s3a://`` scheme
(``s3://`` is used by the ``aws`` CLI, not by Spark).  Pass ``s3a://`` paths.

The pipeline is *idempotent*: writing with mode("overwrite") means a retry
of a failed run re-writes the whole output partition cleanly.
"""

import argparse
import logging
import os
import sys

# Make sibling modules (session, load, preprocess) importable no matter how this
# script is launched (python pipeline.py, spark-submit, or from any CWD).
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from load import read_raw_csv
from preprocess import build_preprocessed
from session import build_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("pipeline")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Perfume ETL pipeline (PySpark)")
    p.add_argument(
        "--raw",
        default="s3a://BUCKET/data/silver/stage1/perfume_metadata_normalized",
        help="S3 or local path to the normalised CSV (use s3a:// for Spark).",
    )
    p.add_argument(
        "--out",
        default="s3a://BUCKET/data/silver/stage2/parquet",
        help="S3 or local directory for the cleaned Parquet (use s3a:// for Spark).",
    )
    p.add_argument("--partition-by", default=None,
                   help="Optional column to partition the output by, e.g. gender.")
    args = p.parse_args()
    # Spark's S3A connector only understands s3a://.  If a user copies an
    # "aws s3" style path (s3://), fix it here instead of failing deep in the read.
    args.raw = args.raw.replace("s3://", "s3a://", 1) if args.raw.startswith("s3://") else args.raw
    args.out = args.out.replace("s3://", "s3a://", 1) if args.out.startswith("s3://") else args.out
    return args


def main() -> None:
    args = parse_args()

    spark = build_spark("perfume-etl-pipeline")

    logger.info("Step 1/3 — raw read from %s", args.raw)
    raw = read_raw_csv(spark, args.raw)

    logger.info("Step 2/3 — preprocess (drop, split lists, parse JSON maps)")
    clean = build_preprocessed(raw)

    writer = clean.write.mode("overwrite")
    if args.partition_by:
        writer = writer.partitionBy(args.partition_by)

    logger.info("Step 3/3 — write Parquet to %s", args.out)
    writer.parquet(args.out)

    clean.printSchema()
    logger.info("Done. Cleaned rows: %d", clean.count())

    spark.stop()


if __name__ == "__main__":
    main()
