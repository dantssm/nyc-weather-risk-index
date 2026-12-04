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

- Weather grid cells covering NYC and each borough's home cell (`src/weather.py`, `silver.weather_cells`)
- Weather download from the Open-Meteo API: batching, rate limiting, resumable initial load, daily re-download of revised days (`src/ingest/open_meteo.py`)
- Silver weather: one row per cell and UTC hour, incremental merge (`src/weather.py`)
- Timezone alignment of crash times (NYC local time, DST) with UTC weather (`src/gold.py`)
- The crash-weather join and its incremental update (`src/gold.py`, `gold.crashes_weather`)
- Hourly weather features and condition labels (`gold.weather_hourly`)
- Weather and join quality checks (`src/weather_checks.py`)
- Weather initial load notebook and weather steps in the daily job (`notebooks/05_weather_initial.py`, `notebooks/04_daily.py`)

## Viktoria Toporovska

## Viktoria Markus
