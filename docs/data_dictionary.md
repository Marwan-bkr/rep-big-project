# Perfume Big Data Project – Data dictionary

Source: `MrBob23/perfume-description` (Hugging Face, CC BY 4.0)
File: `data/bronze/perfume_metadata.csv` – 256 records, 13 columns.

## Raw CSV columns (as scraped)

| Column | Raw CSV type | Notes |
|--------|--------------|-------|
| `title` | string | Perfume name |
| `url` | string | Fragrantica page (dropped in silver) |
| `gender` | string | `for men` / `for women` / `unisex` |
| `description` | string | Marketing text; contains embedded newlines & unescaped `"` |
| `top_notes` | string | comma-separated list, e.g. `Plum, Grapefruit, Bergamot` |
| `middle_notes` | string | comma-separated list |
| `base_notes` | string | comma-separated list |
| `main_accords` | JSON string | `{"woody": 10.0, "sweet": 7.7, ...}` |
| `gender_ratings` | JSON string | `{"female": 34, "male": 1084, ...}` votes |
| `seasonal_ratings` | JSON string | `{"winter": 96.06, "summer": 34.41, ...}` vote percents |
| `price_ratings` | JSON string | `{"ok": 1895, "good value": 893, ...}` votes |
| `image_url` | string | Image link (kept in silver) |
| `scrape_duration_seconds` | string | Dropped in silver |

## Silver schema (output of the Spark ETL, `data/silver/stage2/parquet`)

| Column | Spark type | Example |
|--------|-----------|---------|
| `title` | `string` | `1 Million Lucky Rabanne` |
| `gender` | `string` | `for men` |
| `description` | `string` | paragraph |
| `top_notes` | `array<string>` | `[plum, grapefruit, bergamot]` |
| `middle_notes` | `array<string>` | `[hazelnut, honey, cedar, ...]` |
| `base_notes` | `array<string>` | `[amberwood, patchouli, vetiver, oakmoss]` |
| `main_accords` | `map<string, double>` | `{woody -> 10.0, sweet -> 7.7}` |
| `gender_ratings` | `map<string, int>` | `{female -> 34, male -> 1084}` |
| `seasonal_ratings` | `map<string, double>` | `{winter -> 96.06, fall -> 100.0}` |
| `price_ratings` | `map<string, int>` | `{ok -> 1895, good value -> 893}` |
| `image_url` | `string` | `https://...` |

List tokens are lower-cased and trimmed; map keys are the JSON object keys;
map values are typed (int for vote counts, double for percentages).
