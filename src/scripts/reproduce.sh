#!/usr/bin/env bash
# One-click reproduction of the perfume pipeline.
# Usage:
#   ./src/scripts/reproduce.sh [--s3-on-onyxia]
#
# With the flag --s3-on-onyxia it runs against the Onyxia S3 bucket
# (uses $KUBERNETES_NAMESPACE and s3a:// paths) instead of local files.
#
# Local mirror of the S3 Medallion layout (see README tree):
#   data/bronze/perfume_metadata.csv
#   data/silver/stage1/perfume_metadata_normalized.csv
#   data/silver/stage2/parquet/
#   data/gold/top_notes_ranking/  data/gold/gender_distribution/
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$HERE"

MODE="${1:---local}"

if [[ "$MODE" == "--s3-on-onyxia" ]]; then
  : "${KUBERNETES_NAMESPACE:?set KUBERNETES_NAMESPACE or export it}"
  BUCKET="$KUBERNETES_NAMESPACE"
  RAW="s3a://$BUCKET/data/bronze/perfume_metadata.csv"
  NORM="s3a://$BUCKET/data/silver/stage1/perfume_metadata_normalized"
  OUT="s3a://$BUCKET/data/silver/stage2/parquet"
  GOLD="s3a://$BUCKET/data/gold/"
  PYFLAGS="--master local[*] --packages org.apache.hadoop:hadoop-aws:3.3.6 \
    --py-files $PWD/src/pyspark/session.py,$PWD/src/pyspark/load.py,$PWD/src/pyspark/preprocess.py,$PWD/src/pyspark/__init__.py"
else
  RAW="file://$PWD/data/bronze/perfume_metadata.csv"
  NORM="file://$PWD/data/silver/stage1/perfume_metadata_normalized.csv"
  OUT="file://$PWD/data/silver/stage2/parquet"
  GOLD="$PWD/data/gold"
  PYFLAGS=""
fi

echo "==> Normalising raw CSV -> data/silver/stage1"
python3 src/pyspark/normalize_raw.py \
  --in  data/bronze/perfume_metadata.csv \
  --out data/silver/stage1/perfume_metadata_normalized.csv

echo "==> ETL (silver stage1 -> stage2 Parquet)"
# shellcheck disable=SC2086
python3 src/pyspark/pipeline.py $PYFLAGS --raw "$NORM" --out "$OUT"

ANALYZE_OUT="$PWD/data/silver/intermediate"
[[ "$MODE" == "--s3-on-onyxia" ]] && ANALYZE_OUT="$GOLD"

echo "==> Analytics (silver -> verification parquet)"
python3 src/pyspark/analyze.py --in "$OUT" --out "$ANALYZE_OUT"

echo "==> Export readable results -> data/gold"
mkdir -p data/gold
python3 src/pyspark/export_results.py --in "$OUT" --out data/gold || true

echo "==> Done. Gold outputs:"
find data/gold -type f ! -name "*.crc" ! -name "_SUCCESS" | sort
echo "--- top_notes_ranking (top 5) ---"
head -5 "data/gold/top_notes_ranking"/part-*.csv 2>/dev/null
echo "--- gender_distribution ---"
cat "data/gold/gender_distribution"/part-*.csv 2>/dev/null
