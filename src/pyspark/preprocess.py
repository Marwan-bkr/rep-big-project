# -*- coding: utf-8 -*-
"""
Preprocess the raw perfume CSV into a clean, typed Spark DataFrame.

This is the Spark (PySpark) port of the original pandas snippet found in
`prereal.ipynb`.  Copyright (C) Big Data II project.

Behaviour parity with the pandas notebook is preserved EXCEPT for one
intentional bug fix:

    * pandas  parse_dict() used x.split(',') on the JSON objects
      (gender_ratings, seasonal_ratings, price_ratings, main_accords),
      which produced garbage (['{', '"woody"', ': 10.0', ...]).
      Here we parse real JSON with from_json() into Spark maps.
"""

import logging
from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    MapType,
    StringType,
)

logger = logging.getLogger(__name__)

# list-valued columns: CSV string "Plum, Grapefruit, Bergamot" -> array<string>
LIST_COLUMNS = ["top_notes", "middle_notes", "base_notes"]

# JSON-object columns: '{"woody": 10.0, ...}' -> map<string, double>
MAP_COLUMNS_DOUBLE = ["main_accords"]

# JSON-object columns: '{"female": 34, ...}' -> map<string, int>
MAP_COLUMNS_INT = ["gender_ratings", "price_ratings"]

# JSON-object columns: '{"winter": 96.06, ...}' -> map<string, double>
MAP_COLUMNS_SEASONAL = ["seasonal_ratings"]

# columns that are dropped, same as the pandas snippet
DROP_COLUMNS = ["url", "scrape_duration_seconds"]


def _split_to_array(col: str, lower: bool = True, distinct: bool = True) -> "Column":
    """'Plum, Grapefruit' --(split)--> ['Plum',' Grapefruit'] --(trim+lower)--> list."""
    c = F.split(F.col(col), ",")
    # strip surrounding spaces and lower-case, keep null-safe
    arr = F.transform(
        c,
        lambda s: F.lower(F.trim(s)),
    )
    if distinct:
        arr = F.array_distinct(arr)
    return arr


def _json_to_map(col: str, value_type) -> "Column":
    """Parse a JSON string into a Spark map column, null-safe."""
    map_type = MapType(StringType(), value_type)
    # If the cell is NULL or not valid JSON -> NULL, matching pandas' []
    return F.from_json(F.col(col), map_type)


def build_preprocessed(
    df: DataFrame,
    drop_columns: Optional[list] = None,
    lower: bool = True,
    distinct: bool = True,
) -> DataFrame:
    """
    Apply the full preprocessing to a raw perfume DataFrame.

    Parameters
    ----------
    df
        DataFrame with the raw CSV columns.
    drop_columns
        Columns to drop; defaults to ``DROP_COLUMNS``.
    lower
        Lower-case note/accord tokens (pandas did the same).
    distinct
        Deduplicate tokens inside each list (skipped in the original notebook
        but recommended; set to False for strict parity).
    """
    drop_columns = drop_columns if drop_columns is not None else DROP_COLUMNS

    # 1. drop the unwanted columns
    df = df.drop(*drop_columns)

    # 2. split the comma-separated list columns into arrays
    for col in LIST_COLUMNS:
        df = df.withColumn(col, _split_to_array(col, lower=lower, distinct=distinct))

    # 3. parse the JSON map columns
    for col in MAP_COLUMNS_DOUBLE + MAP_COLUMNS_SEASONAL:
        df = df.withColumn(col, _json_to_map(col, DoubleType()))
    for col in MAP_COLUMNS_INT:
        df = df.withColumn(col, _json_to_map(col, IntegerType()))

    return df


def main() -> None:
    """CLI entrypoint: `python src/pyspark/preprocess.py <raw_csv> <out_parquet>`."""
    import os
    import sys
    # Make sibling modules importable regardless of how this script is launched.
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

    from load import read_raw_csv  # local import kept for a single-file feel
    from session import build_spark

    raw_path = sys.argv[1] if len(sys.argv) > 1 else "s3a://BUCKET/data/silver/stage1/perfume_metadata_normalized"
    out_path = sys.argv[2] if len(sys.argv) > 2 else "s3a://BUCKET/data/silver/stage2/parquet"
    # Normalize s3:// (aws CLI style) to s3a:// (Spark S3A scheme)
    raw_path = raw_path.replace("s3://", "s3a://", 1) if raw_path.startswith("s3://") else raw_path
    out_path = out_path.replace("s3://", "s3a://", 1) if out_path.startswith("s3://") else out_path

    spark = build_spark("perfume-preprocess")
    logger.info("Reading raw CSV from %s", raw_path)
    df = read_raw_csv(spark, raw_path)
    clean = build_preprocessed(df)

    logger.info("Writing cleaned Parquet to %s", out_path)
    clean.write.mode("overwrite").parquet(out_path)

    clean.printSchema()
    spark.stop()


if __name__ == "__main__":
    main()
