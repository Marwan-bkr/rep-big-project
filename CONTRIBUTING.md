# Contributing to {{PROJECT_TITLE}}

## Branch strategy
-  `main` – stable, ready for release  
-  `dev` – integration branch where daily commits are pushed  
-  Feature branches: `feature/<short‑description>`

## Commit cadence
-  Minimum **10 commits** spread over at least **3 different days**.  
-  Each commit must be atomic (one logical change) and include a clear message.

## Pull‑request workflow
1. Push your feature branch to GitHub.  
2. Open a PR against `dev`.  
3. Request review from your teammate.  
4. After approval, merge into `dev`.  
5. When the pipeline is fully tested, merge `dev` → `main`.

## Code‑style & documentation
-  Follow PEP 8 for Python, SQL‑style guidelines for queries.  
-  Update the corresponding `{{PLACEHOLDER}}` sections in `README.md` and `REPORT.md` when you add new files or change the workflow.

## Issue tracking
-  Use the provided GitHub issue template.  
-  Tag issues with `bug`, `enhancement`, or `documentation`.  

*All placeholders (`{{…}}`) must be replaced before the first commit.*
