# Responsibilities

| Person | Area |
|---|---|
| Danylo Tsymbal | Crash data ingestion and pipeline (daily incremental load, raw and cleaned layers) |
| Anastasia Kurylets | Weather API, timezone alignment and the crash-weather join |
| Viktoria Toporovska | Analysis (EDA, statistical tests) |
| Viktoria Markus | Baseline model and dashboard |

## Danylo Tsymbal

- Databricks setup: catalog, schemas, landing volume and permissions (`notebooks/databricks_setup.py`)
- Crash download from the NYC Open Data API (`src/ingest/socrata.py`)
- Bronze load with Auto Loader (`src/bronze.py`)
- Silver cleaning, quarantine and incremental merge (`src/silver.py`)
- Data quality checks and run logs (`src/checks.py`)
- Daily job and its schedule (`notebooks/04_daily.py`, `databricks.yml`)

## Anastasia Kurylets

## Viktoria Toporovska

## Viktoria Markus
