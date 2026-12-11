# Perfume Big Data Project – Project charter

## Purpose

Design and implement an end-to-end big-data pipeline on the Onyxia platform:
raw perfume metadata is ingested from object storage (S3), normalised and
transformed with PySpark, and aggregated to answer a verifiable olfactory
research question.

## Objectives

1. Store raw data on Onyxia S3 (bronze layer).
2. Build a silver layer (clean, typed Parquet) with a PySpark job.
3. Produce gold analytical results answering a research question.
4. Prove execution on the cluster and independently verify one result.

## Scope

- Dataset: `MrBob23/perfume-description` (256 perfumes, CC BY 4.0).
- Stack: PySpark (DataFrames), Onyxia S3 (S3A / MinIO), Parquet, Medallion
  (bronze / silver / gold). No streaming – pure batch.
- Out of scope: ML modelling, real-time ingestion.

## Team and responsibilities

- Marwan BENLKHIR – ETL design, Spark implementation, S3 setup, report.
- Jeremie GALULA – analytics job, independent verification, docs.

## Timeline

- Data model & local Spark port: done.
- S3 upload of raw + normalised data.
- Cluster execution + evidence screenshots.
- Report (≤ 4 pages) and final commit.
