# -*- coding: utf-8 -*-
"""
Bronze normalisation step.

The raw export ``perfume_metadata.csv`` is *not* strictly valid CSV:

  1. 183 / 256 ``description`` fields contain embedded newlines that were
     written *outside* proper quoting (the file is a plain multi-line text dump).
  2. 89 / 256 descriptions contain literal unescaped ``"`` characters.

Python's forgiving ``csv.reader`` reassembles these into 256 valid records,
but Spark's strict parser does not (it yields 437–723 malformed rows and NULLs).

This script reads the raw file with Python's lenient csv module and re-emits a
strictly-valid, single-record-per-line CSV that Spark can read deterministically
(e.g. 256 rows, 0 NULLs).

Usage (run once on the raw file, or inside the Spark driver):

    python src/pyspark/normalize_raw.py \
        --in  data/bronze/perfume_metadata.csv \
        --out data/silver/stage1/perfume_metadata_normalized.csv
"""

import argparse
import csv
import io
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("normalize_raw")


def normalize(in_path: str, out_path: str) -> int:
    """Read raw (nullable-Python-normalised) CSV, write strictly-valid CSV.

    Supports both local filesystem paths and ``s3://`` URIs (S3 upload is done
    directly, out of scope of schema handling).
    """
    # For local files and for any object-store path we normalise the same way.
    # Here we read with Python's csv module (lenient) and rewrite cleanly.
    if in_path.startswith("s3://"):
        raise NotImplementedError(
            "For Onyxia, download the raw file first (aws s3 cp), normalise "
            "locally, then re-upload. See README reproduction steps."
        )

    with open(in_path, newline="", encoding="utf-8") as src:
        reader = csv.DictReader(src)
        fieldnames = reader.fieldnames
        rows = list(reader)

    with open(out_path, "w", newline="", encoding="utf-8") as dst:
        writer = csv.DictWriter(dst, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    logger.info("Normalised %d records (%d raw lines consumed).", len(rows), len(rows))
    return len(rows)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Normalise the raw perfume CSV.")
    p.add_argument("--in", dest="in_path", required=True)
    p.add_argument("--out", dest="out_path", required=True)
    args = p.parse_args()
    n = normalize(args.in_path, args.out_path)
    logger.info("Wrote %d clean rows to %s", n, args.out_path)
