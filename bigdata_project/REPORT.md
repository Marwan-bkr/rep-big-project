# {{PROJECT_TITLE}} – Report (max 4 pages)

## 1. Problem statement & justification
{{PROBLEM_STATEMENT}}  

## 2. Dataset description
-  **Name / source**: {{DATASET_NAME}} – {{DATASET_URL}}  
-  **License**: {{DATASET_LICENSE}}  
-  **Download date**: {{DOWNLOAD_DATE}}  
-  **Size**: {{DATASET_SIZE}} Mo  
-  **Schema**: {{DATASET_SCHEMA_DESCRIPTION}}

## 3. Processing workflow
*(Insert a diagram – e.g., Mermaid, draw.io – in the `docs/` folder and reference it here)*  

```mermaid
flowchart TD
    A[Raw data in S3] --> B[Ingestion step]
    B --> C[Cleaning & transformation]
    C --> D[Analytical model / query]
    D --> E[Processed dataset in S3]
```

### Technical choices
-  **Tool 1** – why chosen, alternative considered, measurement results  
-  **Tool 2** – why chosen, alternative considered, measurement results  

## 4. Data‑quality issues
| Issue | Affected rows | Remedy |
|-------|---------------|--------|
| {{ISSUE_1}} | {{ROWS_1}} | {{FIX_1}} |
| {{ISSUE_2}} | {{ROWS_2}} | {{FIX_2}} |

## 5. Results
-  **Key finding 1**: {{RESULT_1}}  
-  **Key finding 2**: {{RESULT_2}}  

### Limitations
{{LIMITATIONS}}

## 6. Scalability discussion
*If the dataset were 100 × larger (≈ {{DATASET_SIZE}} Mo × 100 = {{DATASET_SIZE_100X}} Mo), we expect …*  

## 7. Evidence
All screenshots referenced below are stored in `evidence/` and must display the Onyxia ID/namespace, date and time.

| # | Description | File |
|---|-------------|------|
| 01 | S3 bucket contents (raw) | `evidence/01_s3_raw.png` |
| 02 | S3 bucket contents (processed) | `evidence/02_s3_processed.png` |
| 03 | Execution trace of step A | `evidence/03_step_A.png` |
| … | … | … |

*Replace each `{{PLACEHOLDER}}` with the actual text before converting this Markdown into the final PDF.*
