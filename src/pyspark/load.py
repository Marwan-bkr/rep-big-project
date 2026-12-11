# -*- coding: utf-8 -*-
"""
Read the raw perfume CSV from S3 / local disk with a sane schema.
"""

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

logger = logging.getLogger(__name__)

# Raw CSV has an untyped header.  We declare the schema explicitly so that
# Catalyst does not have to re-infer it (and so we never silently turn a
# typing failure into NULL the way schema inference tolerates).
RAW_SCHEMA = StructType(
    [
        StructField("title", StringType(), True),
        StructField("url", StringType(), True),
        StructField("gender", StringType(), True),
        StructField("description", StringType(), True),
        StructField("top_notes", StringType(), True),
        StructField("middle_notes", StringType(), True),
        StructField("base_notes", StringType(), True),
        StructField("main_accords", StringType(), True),
        StructField("gender_ratings", StringType(), True),
        StructField("seasonal_ratings", StringType(), True),
        StructField("price_ratings", StringType(), True),
        StructField("image_url", StringType(), True),
        StructField("scrape_duration_seconds", StringType(), True),
    ]
)


def read_raw_csv(spark: SparkSession, path: str) -> DataFrame:
    """Read the raw perfume CSV with our explicit schema.

    Kept column names exactly as the pandas snippet expects them
    (Spark keeps the names verbatim, no renaming needed).

    Notes on the reader options (required by this dataset):
      * ``multiLine=True`` — the ``description`` fields contain embedded
        newlines, so a record can span several physical lines.
      * ``quote="\\""`` and ``escape="\\""`` — the file uses double quotes as
        both the quote and the escape character (CSV ``""`` escaping).  Setting
        them explicitly prevents Spark from silently mis-splitting fields on the
        literal ``"`` characters that appear inside descriptions.

    The input must be CSV with correctly quoted fields (see ``normalize_raw.py``
    which turns the raw, slightly malformed export into such a file).
    """
    return (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("multiLine", True)
        .option("quote", '"')
        .option("escape", '"')
        .schema(RAW_SCHEMA)
        .csv(path)
    )
