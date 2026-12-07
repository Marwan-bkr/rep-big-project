# REP BIG PROJECT

## Authors

- BENLKHIR Marwan
- {{LASTNAME2}}, {{FIRSTNAME2}}

## Prerequisites

- Access to the Onyxia platform https://onyxia.adm.adaltas.cloud/
- Python {{PYTHON_VERSION}} (or other languages you will use)
- {{OTHER_PREREQUISITES}}

## Dataset

| Item          | Value                                                       |
| ------------- | ----------------------------------------------------------- |
| Name          | MrBob23/perfume-description                                 |
| URL           | https://huggingface.co/datasets/MrBob23/perfume-description |
| License       | Creative Commons Attribution 4.0                            |
| Download date | 2026-11-23                                                  |
| Size          | 2.68 Mo                                                     |

## Problem statement

{{PROBLEM_STATEMENT}} *(max 3 sentences)*

## S3 storage layout

- **Raw data bucket / prefix**: `s3://user-m-benlkhir-ece/bronze/`
- **Processed data bucket / prefix**: `s3://user-m-benlkhir-ece/silver/`

## Reproduction procedure

1. Clone the repository  
   
   ```bash
   git clone https://github.com/Marwan-bkr/bigdata_project.git
   cd bigdata_project
   ```

2. Pull the raw dataset into the S3 bucket (replace `{{RAW_BUCKET}}` if needed)  
   
   ```bash
   aws s3 cp {{LOCAL_DATASET_PATH}} s3://{{RAW_BUCKET}}/{{RAW_PREFIX}}/ --recursive
   ```

3. Launch the pipeline (example for a Python script)  
   
   ```bash
   onyxia submit --file src/pipeline.yaml \
                 --parameter raw_bucket={{RAW_BUCKET}} \
                 --parameter raw_prefix={{RAW_PREFIX}} \
                 --parameter processed_bucket={{PROCESSED_BUCKET}} \
                 --parameter processed_prefix={{PROCESSED_PREFIX}}
   ```

4. Verify the output  
   
   ```bash
   aws s3 ls s3://{{PROCESSED_BUCKET}}/{{PROCESSED_PREFIX}}/
   ```

5. (Optional) Restart a failed step: `{{RESTART_INSTRUCTION}}`

## Evidence

All screenshots required for the evaluation are stored in `evidence/` and are referenced in the report.

---  

*For any missing information, replace the corresponding `{{PLACEHOLDER}}` before committing.*
