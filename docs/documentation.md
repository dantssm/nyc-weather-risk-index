# Weather Risk Index for Motor Insurance in NYC: Documentation

**Contents**

1. [Executive summary](#1-executive-summary)
2. [Technical architecture](#2-technical-architecture)
3. [Analysis report](#3-analysis-report)
4. [Data product guide](#4-data-product-guide)
5. [References and data sources](#5-references-and-data-sources)

---

## 1. Executive summary

**Domain.** *Road safety* and *motor insurance risk analytics*, New York City.

**Context.** A *motor insurer* is preparing to launch or expand cover in New York City, including short-term and per-trip products (for example cover for rental and car-sharing drivers). Such products are priced per hour or per trip, so the insurer needs to know how crash risk changes with weather, time of day and borough. Yearly averages hide this. The insurer is new to this market and has little NYC claims history of its own yet. It wants an independent, transparent baseline built from public data to check against its own models. We act as that independent analytics team.

Police crash records give the time and place of each crash, but not the weather at that moment. We enrich every crash with hourly historical weather and measure how conditions relate to crash frequency and severity.

**Main question.** Under which weather conditions, at which times of day and in which boroughs are crashes with injuries more frequent and more severe?

**Supporting questions:**
1. How do rain, snow, fog, wind and temperature changes relate to crash frequency and the number of injuries?
2. Do the effects differ by borough or by time of day (rush hour vs night)?
3. Can the chance that a crash involves injuries be estimated from time, place and weather, and how accurate is such an estimate?

**Core idea.** Combine NYC police crash records with hourly historical weather into one analytical dataset and build a Weather Risk Index that an insurer can use to see when and where risk is higher.

---

## 2. Technical architecture

### 2.1 Overview

The pipeline runs on **Databricks Free Edition** (serverless compute) and stores everything as **Delta tables in Unity Catalog**. It follows the medallion pattern:
 
| Layer | What it holds |
|---|---|
| **Landing** (volume) | Raw JSON files exactly as each API returned them (crashes and weather) |
| **Bronze** | Raw files loaded into tables, all columns as text, plus load metadata |
| **Silver** | Cleaned, typed, deduplicated crashes and weather; rejected rows kept separately |
| **Gold** | Crashes joined with weather, and analytical tables for analysis, model and dashboard |
| **Logs** | One row per pipeline run and per data quality check |

### 2.2 Storage layout

Everything lives in one Unity Catalog catalog, created by `notebooks/databricks_setup.py`:
 
```
nyc_weather_risk
├── bronze
│   ├── landing (volume: raw JSON files + Auto Loader checkpoints)
│   │   ├── crashes/
│   │   └── weather/
│   ├── crashes
│   └── weather
├── silver
│   ├── crashes
│   ├── crashes_quarantine
│   └── weather
├── gold
└── logs
    ├── pipeline_runs
    └── quality_checks
```


**Access control.** Two workspace groups share the catalog:

- `wri_engineers`: read everything, write bronze, silver and gold, write to the landing volume.
- `wri_analysts`: read everything, write gold only.

**Code layout.**

| File | What it does |
|---|---|
| `src/config.py` | Shared settings: catalog name, landing path, dataset ids, page size |
| `src/ingest/socrata.py` | Downloads data from the NYC Open Data API |
| `src/bronze.py` | Loads new landing files into bronze (Auto Loader) |
| `src/silver.py` | Cleans bronze into silver and quarantine |
| `src/checks.py` | Data quality checks on silver |
| `notebooks/databricks_setup.py` | Creates the catalog, schemas, volume and permissions (run once) |
| `notebooks/01_initial_load.py` | Downloads the full history (run once) |
| `notebooks/02_bronze.py` | First bronze load |
| `notebooks/03_silver.py` | First silver build |
| `notebooks/04_daily.py` | The daily job: all steps end to end |
| `databricks.yml` | The scheduled job, as code |
| `requirements.txt` | Python dependencies |

### 2.3 Ingestion

**Source.** [NYC Motor Vehicle Collisions - Crashes](https://data.cityofnewyork.us/Public-Safety/Motor-Vehicle-Collisions-Crashes/h9gi-nx95), published by the NYPD on NYC Open Data through the Socrata API. About 2.3 million rows since July 2012, updated daily.
 
How it works (`src/ingest/socrata.py`):

- The API is read in pages of 50,000 rows (`$limit` / `$offset`), ordered by the internal row id `:id` so pages are stable.
- `$select=:*, *` returns the normal columns plus Socrata's system columns. `:updated_at` is kept because it says when a crash record was last changed.
- An optional `$where` filter limits the download. The daily job uses `:updated_at > <newest :updated_at in bronze>`, so it downloads only rows that are new or changed since the last run.
- Each page is saved as one JSON-lines file in a new folder named by the run time. Raw files are never overwritten, so any load can be replayed.
- Network errors are retried up to 5 times with exponential backoff.

### 2.4 Bronze

`src/bronze.py` uses **Databricks Auto Loader**:

- It reads only JSON files it has not seen before. Which files are done is stored in a checkpoint folder in the landing volume.
- All columns are loaded as text, so a bad value in the source can never make the load fail. Typing happens in silver.
- Two columns are added: `_ingested_at` and `_source_file`, for tracing.
- It runs with `trigger(availableNow=True)`: process everything new, then stop. This gives "only new files" behaviour inside a normal batch job.

Bronze is append-only. When the city changes a crash, the new version is appended next to the old one, and silver keeps the newest.

### 2.5 Silver
 
`build_silver_crashes` in `src/silver.py` is incremental:

- **First run:** if `silver.crashes` does not exist, it is built from all of bronze.
- **Later runs:** only bronze rows with `_ingested_at` newer than anything already in silver or quarantine are processed. They are merged into `silver.crashes` on `collision_id` (Delta `MERGE`: update if the crash exists, insert if not), and bad rows are appended to quarantine.

Each batch goes through these steps:

1. **Timestamp.** `crash_date` and `crash_time` are combined into `crash_ts`. Then from it comes a clean `crash_date` and `crash_hour` (the timestamp cut to the hour, the key for the weather join). Times are NYC local time with no timezone in the source.
2. **Types.** Coordinates become `double`, the injured/killed counts become `int`, `:updated_at` becomes the timestamp `updated_at`. `borough` is trimmed and upper-cased. `collision_id` stays text.
3. **Safe casting.** Free Edition uses ANSI SQL mode, where a normal cast fails the whole job on one bad value. All conversions use `try_cast` / `try_to_timestamp`, which return null instead.
4. **Coordinates.** Points outside a box around NYC (lat 40.4 to 41.0, lon -74.3 to -73.6), such as `0, 0`, are set to null. The crash itself is kept.
5. **Quarantine.** Rows with no `collision_id` or no valid `crash_ts` cannot be used or joined, so they go to `silver.crashes_quarantine` instead of being dropped silently. A `reason` column says why (`missing collision_id` or `bad crash_ts`).
6. **Deduplication.** For each `collision_id`, only the newest version is kept (`row_number` over `updated_at`, then `_ingested_at`, descending). Rows from one bronze load share the same `_ingested_at`, so the source's `updated_at` decides first. Together with the `MERGE`, this is how corrections from the city replace older versions.
7. **Columns.** Only technical columns are dropped (`location` duplicates lat/lon, plus Socrata/Auto Loader metadata). All business columns stay in silver; trimming for a specific use happens in gold.

### 2.6 Weather and the crash-weather join

### 2.7 Gold layer

### 2.8 Automation

The daily job is defined as code in `databricks.yml` (Databricks Asset Bundle):

- **Job:** `nyc_daily_crashes`, one task running `notebooks/04_daily`.
- **Schedule:** every day at 06:00 America/New_York.
- **Code source:** the `main` branch of the GitHub repository, so the job always runs committed code.
- **Compute:** serverless, environment version 6.

Each run:

1. **Downloads** every crash whose `:updated_at` is newer than the newest one in bronze. This catches new crashes and corrections to old ones, whatever their crash date, and each version is downloaded only once.
2. **Bronze:** Auto Loader picks up only the new files.
3. **Silver:** the new rows are cleaned and merged into silver (2.5).
4. **Quality checks** (2.9). If any check fails, the job fails and Databricks marks the run as failed.
5. **Run log:** one row in `logs.pipeline_runs` with run time, rows downloaded, silver row count and status.

### 2.9 Data quality and monitoring

`src/checks.py` runs on silver after every build and writes each result to `logs.quality_checks`:

| Check | Rule |
|---|---|
| `silver_not_empty` | silver has rows |
| `no_null_ids` | no null `collision_id` |
| `no_duplicate_ids` | each `collision_id` appears once |
| `dates_in_range` | `crash_date` between 2012-07-01 and today |
| `coords_in_nyc` | fewer than 1% of rows with coordinates fall outside NYC |

Together with `logs.pipeline_runs` this gives a history of every run: how much data came in, how big silver is, and whether quality held.

### 2.10 Design decisions and limitations

- **Free Edition limits.** Serverless only, a daily compute quota and a limit on concurrent tasks. The daily pipeline is one small task, well inside these limits. Outbound internet is limited to approved domains; both `data.cityofnewyork.us` and `archive-api.open-meteo.com` were tested and work.
- **Incremental by `:updated_at`.** An earlier version re-downloaded the last 30 days every day. That missed corrections to older crashes and filled bronze and quarantine with repeated rows. Filtering on `:updated_at` fixes both. Socrata gives a whole batch of changed rows the same `:updated_at`, so the full timestamp (with milliseconds) is used. A cut-off timestamp would re-download the last batch.
- **Bronze keeps history.** Every version of a crash stays in bronze, so any load can be replayed. Silver holds only the newest.
- **Silver merge.** Silver is merged, not rebuilt, so a daily run touches only the changed rows. To rebuild silver from scratch, drop `silver.crashes` and `silver.crashes_quarantine`, and the next run takes the first-run path.
- **Failed runs.** `logs.pipeline_runs` is written only when a run succeeds; failed runs are visible in the Databricks job run history and in `logs.quality_checks`.
- **No timezone in source.** Crash times are NYC local time without a timezone; this is handled in the weather join (2.6).

### 2.11 Dependencies

The pipeline runs on Databricks serverless environment version 6, which already provides packages used, which are listed in `requirements.txt`.

---

## 3. Analysis report

---

## 4. Data product guide

---

## 5. References and data sources

### Data sources

1. [**NYC Motor Vehicle Collisions - Crashes**. New York City Police Department, NYC Open Data](https://data.cityofnewyork.us/Public-Safety/Motor-Vehicle-Collisions-Crashes/h9gi-nx95). Used under the [NYC Open Data terms of use](https://www.nyc.gov/main/terms-of-use).
2. [**Open-Meteo Historical Weather API.**](https://open-meteo.com/en/docs/historical-weather-api) Data licensed under CC BY 4.0, free for non-commercial use.

### Tools and documentation

3. [Socrata SoQL query documentation.](https://dev.socrata.com/docs/queries/)
4. [Databricks Auto Loader.](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/)
5. [Databricks medallion architecture.](https://www.databricks.com/glossary/medallion-architecture)
6. [Databricks Free Edition limitations.](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
7. [Databricks Asset Bundles.](https://docs.databricks.com/aws/en/dev-tools/bundles/)
8. [Delta Lake.](https://delta.io/)
