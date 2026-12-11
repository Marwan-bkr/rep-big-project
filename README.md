# Perfume Olfactory Analytics (Big Data II)

## Authors

- BENLKHIR Marwan
- GALLULA Jeremie

## Prerequisites

- Access to the Onyxia platform: https://onyxia.adm.adaltas.cloud/
- The `vscode-pyspark` service (Spark + AWS CLI), cpu 4000m / memory 4000Mi
- Python 3.11+ with PySpark ≥ 3.5 (for local reproduction); `hadoop-aws:3.3.6`
- An S3 bucket on Onyxia (equals `$KUBERNETES_NAMESPACE`)

## Dataset

| Item          | Value                                                       |
| ------------- | ----------------------------------------------------------- |
| Name          | MrBob23/perfume-description                                 |
| URL           | https://huggingface.co/datasets/MrBob23/perfume-description |
| License       | Creative Commons Attribution 4.0                            |
| Download date | 2026-11-23                                                  |
| Size          | 0.40 Mo (256 rows × 13 cols)                                |

## Problem statement

Which single olfactory note is most prevalent across the top, middle and base
layers of the perfumes, and how do they split by target gender? We answer it
with a reproducible PySpark Medallion pipeline (bronze → silver → gold) running
on Onyxia, raw data read from S3 and processed data written back to S3.

## Repository structure

```
.
├── README.md                         # this file (spec-required)
├── REPORT.md                         # 4-page report answering the brief
├── LICENSE
├── CONTRIBUTING.md
├── .gitignore
├── data/                             # local mirror of the Onyxia S3 bucket
│   ├── bronze/
│   │   └── perfume_metadata.csv                # raw scraped data
│   ├── silver/
│   │   ├── stage1/
│   │   │   └── perfume_metadata_normalized.csv # normalised CSV
│   │   └── stage2/
│   │       └── parquet/                        # clean typed DataFrame (part-*.parquet)
│   └── gold/
│       ├── top_notes_ranking/                  # note prevalence (part-*.csv)
│       └── gender_distribution/                # perfumes per gender (part-*.csv)
├── docs/
│   ├── project_charter.md
│   ├── data_dictionary.md
│   └── workflow_diagram.mmd
├── src/
│   ├── pyspark/                      # all pipeline code (PySpark)
│   │   ├── __init__.py
│   │   ├── session.py                # SparkSession builder incl. S3A config
│   │   ├── load.py                   # raw CSV reader with schema
│   │   ├── preprocess.py             # transformations (lists + JSON maps)
│   │   ├── pipeline.py               # ETL entrypoint (bronze→silver)
│   │   ├── analyze.py                # analytics (silver→gold)
│   │   ├── export_results.py         # readable gold CSVs
│   │   ├── normalize_raw.py          # bronze normalisation (fix quotes)
│   │   └── requirements.txt
│   ├── scripts/
│   │   ├── reproduce.sh              # one-click pipeline runner
│   │   ├── REPRODUCE.md              # Onyxia step-by-step guide
│   │   └── pipeline.yaml             # spark-submit parameters
│   └── .gitkeep
├── evidence/                         # graded screenshots (namespace + date)
└── k8s/                              # (empty placeholders; k8s not used)
```

> `data/**/part-*` are Spark output objects; `_SUCCESS` marker files confirm a
> clean, complete write.

## S3 storage layout

The repo mirrors the Onyxia bucket under `data/`, following the Medallion
architecture (see the repository tree above). Bucket prefixes:

- **Bronze**: `s3://user-m-benlkhir-ece/data/bronze/perfume_metadata.csv`
- **Silver stage 1**: `s3://user-m-benlkhir-ece/data/silver/stage1/perfume_metadata_normalized`
- **Silver stage 2**: `s3://user-m-benlkhir-ece/data/silver/stage2/parquet`
- **Gold**: `s3://user-m-benlkhir-ece/data/gold/top_notes_ranking` and `.../data/gold/gender_distribution`

### A note on connecting Spark to S3

Connecting **Spark itself** to Onyxia's S3 was straightforward: the
`vscode-pyspark` service injects the endpoint and temporary STS credentials as
environment variables, and a few `spark.hadoop.fs.s3a.*` settings (plus the
`TemporaryAWSCredentialsProvider`) give a working `SparkSession`. **Calling that
S3 connection from within our submitted code was the difficult part**: the
credentials are not read automatically by the S3A connector, so every batch
script had to rebuild the session with the S3A config *inside* its own
`SparkSession.builder`, ship the sibling modules via `--py-files`, use the
`s3a://` scheme, and only then could `.read.csv()/.write.parquet()` reach the
bucket. This is why the S3A wiring lives in `src/pyspark/session.py` and every
entrypoint reads from `data/`.

## Reproduction procedure

Clone:

```bash
git clone https://github.com/Marwan-bkr/rep-big-project.git
cd rep-big-project
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"   # your Onyxia bucket
```

Push the raw dataset to S3 (bronze):

```bash
aws s3 --profile default cp data/bronze/perfume_metadata.csv "s3://$LAB_BUCKET_NAME/data/bronze/perfume_metadata.csv"
```

Normalise locally and push to silver/stage1:

```bash
python3 src/pyspark/normalize_raw.py \
  --in  data/bronze/perfume_metadata.csv \
  --out data/silver/stage1/perfume_metadata_normalized.csv

aws s3 --profile default cp data/silver/stage1/perfume_metadata_normalized.csv \
  "s3://$LAB_BUCKET_NAME/data/silver/stage1/perfume_metadata_normalized"
```

Run the ETL (silver stage1 → stage2 Parquet) with Spark:

```bash
spark-submit \
  --master local[*] \
  --packages org.apache.hadoop:hadoop-aws:3.3.6 \
  --py-files "$PWD/src/pyspark/session.py,$PWD/src/pyspark/load.py,$PWD/src/pyspark/preprocess.py,$PWD/src/pyspark/__init__.py" \
  src/pyspark/pipeline.py \
  --raw  "s3a://$LAB_BUCKET_NAME/data/silver/stage1/perfume_metadata_normalized" \
  --out  "s3a://$LAB_BUCKET_NAME/data/silver/stage2/parquet"
```

Run the analytics (silver → gold):

```bash
python3 src/pyspark/analyze.py \
  --in  "s3a://$LAB_BUCKET_NAME/data/silver/stage2/parquet" \
  --out "s3a://$LAB_BUCKET_NAME/data/gold/"
```

Verify the output buckets and recompute the golden number independently:

```bash
aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/data/silver/stage2/parquet" --recursive
aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/data/gold/" --recursive

# independent check
python3 src/pyspark/export_results.py \
  --in  "s3a://$LAB_BUCKET_NAME/data/silver/stage2/parquet" --out data/gold
```

**Restart a failed step:** the pipeline writes with `mode("overwrite")`, so a
failed run is idempotent — just re-run the same `spark-submit` (S3 credentials
are temporary; re-copy from *Data Storage → S3 → Profile Details* if the
service restarted).

## Evidence

All required screenshots are stored in `evidence/` and referenced in
`REPORT.md`. Each must show the Onyxia namespace and date/time.
