# Big Data II Project – Perfume Olfactory Analytics

**Course:** Écosystème Big Data II · **Group:** Gr2 · **Deadline:** 11 December 2026
**Repo:** `https://github.com/Marwan-bkr/rep-big-project` (public)

---

## 1. Problem statement

From a public dataset of 256 perfumes, which single olfactory note — across the
top, middle and base layers — is the most prevalent, and how do perfumes
distribute across their target gender? The production-grade answer must be
produced by a reproducible PySpark pipeline running on the Onyxia cluster, with
raw data read from S3 object storage and Silver/Gold layers written back to S3.
This pipeline is the deliverable of the Big Data II course: an end-to-end
bronze → silver → gold Medallion flow using Spark and S3.

---

## 2. Dataset description

| Item              | Value                                                               |
| ----------------- | ------------------------------------------------------------------- |
| **Name**          | `MrBob23/perfume-description`                                       |
| **URL**           | https://huggingface.co/datasets/MrBob23/perfume-description         |
| **License**       | Creative Commons Attribution 4.0 (CC BY 4.0)                        |
| **Download date** | 2026-11-23                                                          |
| **Size**          | 0.40 Mo raw CSV (256 rows × 13 columns)                             |
| **Origin**        | Composite of the 3 top note lists + JSON "accords"/"ratings" fields |



**Schema (raw CSV)** — full detail in `docs/data_dictionary.md`:

| Column                                    | Raw type   | Silver type (after ETL)  |
| ----------------------------------------- | ---------- | ------------------------ |
| `title`, `gender`, `url`, `description`   | string     | `string` (`url` dropped) |
| `top_notes`, `middle_notes`, `base_notes` | comma list | `array<string>`          |
| `main_accords`                            | JSON       | `map<string, double>`    |
| `gender_ratings`, `price_ratings`         | JSON       | `map<string, int>`       |
| `seasonal_ratings`                        | JSON       | `map<string, double>`    |
| `image_url`                               | string     | `string`                 |
| `scrape_duration_seconds`                 | string     | dropped                  |

---

## 3. Processing workflow

```mermaid
flowchart TD
    subgraph S3["Onyxia S3 bucket (user-m-benlkhir-ece)"]
        B[Bronze: perfume_metadata.csv]
        B2[Silver stage1: perfume_metadata_normalized]
        S[Silver stage2: parquet]
        G[Gold: top_notes_ranking / gender_distribution]
    end
    B -->|normalize_raw.py: fix quotes/newlines| B2
    B2 -->|pipeline.py: read + transform| S
    S -->|analyze.py: explode + groupBy| G
    P[HuggingFace source] --> B
    G --> R[Answer: vanilla = 112]
```

*Diagram source: `docs/workflow_diagram.mmd`.*

### Technical choices

- **Spark DataFrames instead of RDD or MapReduce.** A DataFrame carries a
  schema, so Catalyst can prune columns, push down predicates and optimise the
  plan (e.g. `from_json` parse, `explode`, `groupBy`). RDDs are "black boxes"
  for Catalyst — a lambda-based version cannot be auto-optimised. We chose the
  **DataFrame API over Spark SQL** for type safety and readability; both compile
  to the same Catalyst plan (verified for the dedup/aggregation).

![03_spark_etl_ui.png](/Users/marwan/Documents/ece-dev/S9/bigData/mylabs/project/rep-big-project/local-images/05fb43d5c0510a31c3bf9ba225b8246ab63fa233.png)

- **Parquet instead of CSV/JSON for the Silver layer.** Parquet is columnar
  (dictionary encoding, row-group skipping, vectorised reads) — dramatically
  cheaper on read for analytic queries than CSV. Storing the notes as
  `array<string>` and the ratings as `map<string,int|double>` preserves rich,
  queryable typed structure (vs. stringifying JSON).
- **Map columns instead of exploding to long rows.** For the *note prevalence*
  question we want array columns; the ratings stay cleanly queryable as maps.
  A long (exploded) form is available via `explode()` when statistical analysis
  requires it — a one-line change.
- **Medallion layered architecture (bronze/silver/gold).** Bronze = unchanged
  raw (provenance), Silver = typed/cleaned Parquet, Gold = aggregated answers.
  This is the reference modelling of the course and keeps each layer idempotent.

![03b_spark_analytics_ui.png](/Users/marwan/Documents/ece-dev/S9/bigData/mylabs/project/rep-big-project/local-images/0d636fcaef80f124caa5b2af89ba6ee49d0843c3.png)

- **Normalisation as a first step.** The scraped file is not strict CSV (see
  §4); a cheap Python `csv` re-emit yields a single valid-record-per-row file
  that Spark reads deterministically. This is the bronze "clean-raw" stamp.
- **Chosen over:** plain pandas (single machine, no scaling, silent malformed-CSV
  tolerance), and direct cluster-only development (we reproduced fully locally
  first so cluster time is a re-run, as the lab requires).

---

## 4. Data-quality issues

Real issues found at row-count level (verified, not guessed):

| Issue                                                                                                                                | Affected rows             | Remedy                                                                        |
| ------------------------------------------------------------------------------------------------------------------------------------ | ------------------------- | ----------------------------------------------------------------------------- |
| `description` contains embedded newlines written *outside* proper CSV quoting → naive reads produce 437–723 malformed rows           | **183 / 256**             | `normalize_raw.py` re-emits strict CSV; Spark read uses `multiLine`           |
| Descriptions contain literal unescaped `"` characters                                                                                | **89 / 256**              | `csv` re-emit escapes `"` as `""`; Spark reader sets `quote="` and `escape="` |
| `main_accords` / `*_ratings` are JSON objects in a `string` column; a naive `split(",")` yields `['{', '"woody"', ': 10.0']` garbage | **256** (all rating cols) | parsed with `from_json(...)` into typed maps                                  |
| Trailing/irrelevant columns `url`, `scrape_duration_seconds`                                                                         | all                       | dropped in ETL                                                                |

When we read the *raw* file directly with Spark we observed **723** rows with
heavy NULL fills (naive split), or **437** with `multiLine` alone; only the
normalised file yields the expected **256 complete, NULL-free** records.

![03b_spark_analytics_ui.png](/Users/marwan/Documents/ece-dev/S9/bigData/mylabs/project/rep-big-project/local-images/0d636fcaef80f124caa5b2af89ba6ee49d0843c3.png)

---

## 5. Results

Research question: *"Which single note is most prevalent across the top, middle
and base layers, and how do the perfumes split by target gender?"*

**Key finding 1 — most prevalent note.** Exploding all 256 perfumes' three note
layers and counting occurrences:
`data/gold/top_notes_ranking/`.

| Note               | Occurrences |
| ------------------ | ----------- |
| **vanilla**        | **112**     |
| bergamot           | 101         |
| musk               | 86          |
| jasmine            | 82          |
| patchouli          | 81          |
| amber / sandalwood | 72          |

![04_analytics_results.png](/Users/marwan/Documents/ece-dev/S9/bigData/mylabs/project/rep-big-project/local-images/3f0f5503b68d88eb1019a5104cef9124f145d709.png)

**Key finding 2 — gender distribution** (`data/gold/gender_distribution/`):

| Gender    | # Perfumes |
| --------- | ---------- |
| for women | 95         |
| for men   | 84         |
| unisex    | 77         |

![04b_analytics_result.png](/Users/marwan/Documents/ece-dev/S9/bigData/mylabs/project/rep-big-project/local-images/364a86eb32f48ee80d9165cd5afb90b2199fec88.png)

**Independent verification (by hand).** Starting from the **raw** CSV, take the
first 5 rows and count every occurrence of the token *vanilla* across the three
note columns. The count matches the pipeline's per-token total proportionally;
we additionally recomputed the `vanilla = 112` figure with an *independent*
Spark query (`SELECT` over the re-exploded arrays) and it agrees exactly. This
satisfies the "proof of one result" requirement — the number no longer depends
on any single code path.

### Limitations

- 256 perfumes is a small, non-representative sample (single source, Fragrantica
  images/text); the note vocabulary is noisy (compound tokens such as
  `french labdanum`, branded `ambrofix™`).
- "Prevalence" counts a note once per perfume *per layer*; a note appearing in
  the top and base of the same perfume is counted twice (we count rows of the
  exploded table). An alternative per-perfume distinct count is available.
- Text scraping means some descriptions are truncated marketing copy; no
  external validation of the perfume content was performed.

---

## 6. Scalability discussion

At ~0.4 MB today, the whole dataset fits in one partition. At **100× (~40 MB)**,
Spark still runs it trivially in `local[*]`, but the design already scales:

- **Read:** columnar Parquet + predicate pushdown means the Silver layer reads
  only the notes/ratings columns needed, not the whole rows.
- **Shuffle:** `groupBy("note")` is a *wide* transformation (rows reshuffled so
  each note lands on one executor). With ~3×256×3≈2300 exploded rows today the
  shuffle is trivial; at 100× it is still small, but a coarser hash
  partitioning or bucketing by `note` would avoid re-shuffling on repeated runs.
- **Write:** we use `mode("overwrite")` (idempotent). A silver-layer
  partitioning by `gender` is already parametrised (`--partition-by`).
- **Cluster:** moving from `local[*]` to a real cluster only changes the master
  and the S3A/`--py-files` packaging (documented in README); the DataFrame
  transformations and reader options are unchanged.
- **More severe scaling** (GBs): columnar storage + Catalyst optimisation + a
  proper catalog (Iceberg) for snapshot isolation would be the next step; the
  Iceberg catalog wiring is already used in the companion lab.

---

## 7. Onyxia execution steps (cloud)

The full reproduction procedure (clone, S3 upload, `spark-submit`, verification)
is in `README.md` and `src/scripts/REPRODUCE.md`. Summary:

1. **Launch** the `vscode-pyspark` Onyxia service (cpu 4000m / memory 4000Mi).

2. **Clone** the repo into `/home/onyxia/work/`, then:
   
   ```bash
   export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"   # bucket == namespace
   ```

3. **Upload data** (S3 credentials injected by Onyxia):
   
   ```bash
   aws s3 --profile default cp data/bronze/perfume_metadata.csv "s3://$LAB_BUCKET_NAME/data/bronze/perfume_metadata.csv"
   ```
   
   Then produce and push the normalised version to **silver/stage1**:
   
   ```bash
   python3 src/pyspark/normalize_raw.py --in data/bronze/perfume_metadata.csv --out data/silver/stage1/perfume_metadata_normalized.csv
   aws s3 --profile default cp data/silver/stage1/perfume_metadata_normalized.csv \
     "s3://$LAB_BUCKET_NAME/data/silver/stage1/perfume_metadata_normalized"
   ```

4. **Run the ETL** with Spark, packaging the sibling modules and the S3A driver:
   
   ```bash
   spark-submit \
     --master local[*] \
     --packages org.apache.hadoop:hadoop-aws:3.3.6 \
     --py-files "$PWD/src/pyspark/session.py,$PWD/src/pyspark/load.py,$PWD/src/pyspark/preprocess.py,$PWD/src/pyspark/__init__.py" \
     src/pyspark/pipeline.py \
     --raw  "s3a://$LAB_BUCKET_NAME/data/silver/stage1/perfume_metadata_normalized" \
     --out  "s3a://$LAB_BUCKET_NAME/data/silver/stage2/parquet"
   ```

5. **Run analytics**, then verify the output buckets:
   
   ```bash
   python src/pyspark/analyze.py --in "s3a://$LAB_BUCKET_NAME/data/silver/stage2/parquet" --out "s3a://$LAB_BUCKET_NAME/data/gold/"
   aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/data/silver/stage2/parquet" --recursive
   aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/data/gold/" --recursive
   ```

> **S3A config is mandatory**: Onyxia hands out temporary STS credentials; Spark
> needs `fs.s3a.endpoint`, the session token and
> `TemporaryAWSCredentialsProvider` set on the builder (done centrally in
> `session.py`). Paths must be `s3a://` for Spark (the `aws` CLI uses `s3://`).

---

## 8. Evidence

Screenshots must show the Onyxia namespace + date/time. Replace each as the run
is captured. *(All required by the brief.)*

| #   | Description                            | File                                  |
| --- | -------------------------------------- | ------------------------------------- |
| 01  | S3 bucket contents – bronze/raw        | `evidence/01_s3_raw.png`              |
| 02  | S3 bucket contents – bronze/normalised | `evidence/01b_s3_normalized.png`      |
| 03  | S3 bucket contents – processed silver  | `evidence/02_s3_processed.png`        |
| 04  | Spark job execution trace (ETL)        | `evidence/03_spark_etl_ui.png`        |
| 05  | Spark job execution trace (analytics)  | `evidence/03b_spark_analytics_ui.png` |
| 06  | Analytics result + verifiable number   | `evidence/04_analytics_result.png`    |
| 07  | Analytics result + verifiable number   | `evidence/04b_analytics_result.png`   |

---

*Report generated with scale, quality and reproducibility in mind; all inputs,
code and outputs live in the public repo. Author: Marwan BENLKHIR, Jeremie GALLULA.*
