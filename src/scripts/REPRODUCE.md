# Onyxia reproduction guide – Perfume pipeline

Step-by-step, run-from-scratch instructions for the Onyxia cluster
(https://onyxia.adm.adaltas.cloud/). The repo mirrors the S3 bucket under
`data/` (see `README.md` tree).

## A. Launch the service
1. In the catalog, start **`vscode-pyspark`** (cpu 4000m / memory 4000Mi).
2. Open the **Terminal** in the launched VS Code.
3. Verify the Spark + S3A runtime:
   ```bash
   pyspark --version
   ls $SPARK_HOME/jars | grep -E "hadoop-aws|aws-java-sdk-bundle"   # S3A classes
   ```

## B. Clone and configure
```bash
cd /home/onyxia/work
git clone https://github.com/Marwan-bkr/rep-big-project.git
cd rep-big-project
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"   # your bucket == your namespace
echo "bucket: $LAB_BUCKET_NAME"
```
If the service restarted, re-copy the temporary AWS credentials from
*Data Storage → S3 → Profile Details* (they are injected as env vars:
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`,
`AWS_S3_ENDPOINT`).

## C. Upload data (bronze + silver/stage1)
```bash
python3 src/pyspark/normalize_raw.py \
  --in  data/bronze/perfume_metadata.csv \
  --out data/silver/stage1/perfume_metadata_normalized.csv

aws s3 --profile default cp data/bronze/perfume_metadata.csv \
  "s3://$LAB_BUCKET_NAME/data/bronze/perfume_metadata.csv"
aws s3 --profile default cp data/silver/stage1/perfume_metadata_normalized.csv \
  "s3://$LAB_BUCKET_NAME/data/silver/stage1/perfume_metadata_normalized"
```
`aws` CLI uses `s3://`; Spark uses `s3a://`. Verify:
```bash
aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/data/bronze/" --recursive
aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/data/silver/stage1/" --recursive
```

## D. Run the ETL (silver stage1 → stage2)
```bash
spark-submit \
  --master local[*] \
  --packages org.apache.hadoop:hadoop-aws:3.3.6 \
  --py-files "$PWD/src/pyspark/session.py,$PWD/src/pyspark/load.py,$PWD/src/pyspark/preprocess.py,$PWD/src/pyspark/__init__.py" \
  src/pyspark/pipeline.py \
  --raw  "s3a://$LAB_BUCKET_NAME/data/silver/stage1/perfume_metadata_normalized" \
  --out  "s3a://$LAB_BUCKET_NAME/data/silver/stage2/parquet"
```
Expected final log: `Done. Cleaned rows: 256`.

> **If it fails on S3**: the five S3A requirements are (1) `hadoop-aws` jar on
> the classpath, (2) `s3a://` scheme, (3) S3A builder config incl.
> `TemporaryAWSCredentialsProvider` (in `session.py`), (4) bucket exists with
> valid creds, (5) the object exists. Check env + jar:
> ```bash
> env | grep AWS_
> ls $SPARK_HOME/jars | grep hadoop-aws
> aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/data/silver/stage1/perfume_metadata_normalized"
> ```

## E. Run analytics (silver → gold)
```bash
python3 src/pyspark/analyze.py \
  --in  "s3a://$LAB_BUCKET_NAME/data/silver/stage2/parquet" \
  --out "s3a://$LAB_BUCKET_NAME/data/gold/"
```

## F. Verify & independent check
```bash
# list the produced silver/gold objects
aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/data/silver/stage2/parquet" --recursive
aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/data/gold/" --recursive

# recompute the golden number independently
python3 src/pyspark/export_results.py \
  --in  "s3a://$LAB_BUCKET_NAME/data/silver/stage2/parquet" --out data/gold
```
Golden number to verify: **vanilla = 112** occurrences across all note layers.

## G. Evidence screenshots
Capture each (must show namespace + date/time) → save in `evidence/` as named
in `REPORT.md` §8: S3 bronze, S3 silver/gold, Spark ETL UI trace, Spark
analytics trace, analytics result, clean reproduction, independent verification.
