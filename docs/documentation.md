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
│   ├── weather_cells
│   └── weather
├── gold
│   ├── weather_hourly
│   └── crashes_weather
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
| `src/config.py` | Shared settings: catalog name, landing path, dataset ids, page size, weather variables and limits |
| `src/ingest/socrata.py` | Downloads data from the NYC Open Data API |
| `src/bronze.py` | Loads new landing files into bronze (Auto Loader) |
| `src/silver.py` | Cleans bronze into silver and quarantine |
| `src/checks.py` | Data quality checks on silver |
| `src/ingest/open_meteo.py` | Downloads hourly weather from the Open-Meteo Historical Weather API |
| `src/weather.py` | Weather grid cells, silver weather, gold weather features |
| `src/gold.py` | Timezone alignment and the crash-weather join |
| `src/weather_checks.py` | Data quality checks on weather and the join |
| `notebooks/databricks_setup.py` | Creates the catalog, schemas, volume and permissions (run once) |
| `notebooks/01_initial_load.py` | Downloads the full history (run once) |
| `notebooks/02_bronze.py` | First bronze load |
| `notebooks/03_silver.py` | First silver build |
| `notebooks/04_daily.py` | The daily job: all steps end to end |
| `notebooks/05_weather_initial.py` | Weather cells, full weather history and the first join (run once) |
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

**Source.** [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) (`archive-api.open-meteo.com`), no API key. With the default `best_match` setting it combines ECMWF reanalysis (ERA5, ERA5-Land) and the ECMWF IFS model on a grid of about 7 km (0.07° of latitude).

**Variables (10).** `temperature_2m` (°C), `relative_humidity_2m` (%), `precipitation`, `rain` (mm), `snowfall` (cm), `snow_depth` (m), `weather_code` (WMO), `cloud_cover` (%), `wind_speed_10m`, `wind_gusts_10m` (km/h). Open-Meteo counts a request with more than 10 variables as more than one API call, so we stop at 10. Visibility is not available in the historical data, so fog is approximated (see below).

#### Grid cells (`silver.weather_cells`)

Open-Meteo snaps any requested point to the nearest grid cell, so the real unit of weather is the cell, not the point. `discover_cells` in `src/weather.py`:

1. Sends a dense set of points over the NYC box (every 0.035°, half the grid spacing, so no cell is missed) in one cheap request for a single day. About 220 points fall into 36 distinct cells.
2. Assigns every crash with coordinates to its nearest cell and keeps only cells that are nearest for at least 500 crashes. This drops cells over water and New Jersey.
3. Picks a **home cell** for each borough: the cell with most of that borough's crashes.

Weather is then downloaded once per kept cell, never per crash. This is why the API limit is not the main difficulty.

**Example of why cells matter:** the centre of Manhattan (40.78, -73.97) snaps to a cell centred in New Jersey (40.81, -74.02), because Manhattan lies between cell centres. Requesting one point per borough would quietly use New Jersey weather for Manhattan; assigning crashes to their nearest cell avoids hiding this.

#### Ingestion (`src/ingest/open_meteo.py`)

- **One request per year for all cells at once** (Open-Meteo accepts lists of coordinates). Each cell is requested by the point that found it during discovery (`req_lat`, `req_lon`), not by its centre: near the coast a cell's own centre can snap to a neighbouring cell (found on the real data for the cell at 40.5975, -73.7058). The code checks that every response comes back for the expected cell and stops if not.
- Times are requested in **UTC** (`timezone=GMT`). UTC has no daylight saving time, so every hour exists exactly once.
- Each cell's response is saved as one JSON line in the landing volume, exactly as returned plus `_cell_id`, the requested period and the request time: `landing/weather/history/<start>_<end>.json` for the initial load, `landing/weather/<run time>/<start>_<end>.json` for daily runs.
- **API limits.** The free tier allows 600 calls per minute, 5,000 per hour and 10,000 per day, and a long request counts as several calls (one per 14 days per location). The full history is about 5,000 calls, so the downloader waits after each request to stay under 4,000 calls per hour (the initial load takes about 80 minutes). On HTTP 429 it waits and retries; if the daily limit is reached it stops with a clear message.
- **Resumable.** Years already on disk are skipped, so a stopped initial load continues where it ended.
- **Daily runs** re-download the last 14 days. The newest days come from a forecast model and are replaced by reanalysis about 5 days later, so recent values change; re-downloading picks up the corrections. If the job has not run for more than 14 days, the window starts at the last day in silver, so no gap appears.

**Bronze.** The same Auto Loader function as crashes (`load_bronze(spark, "weather")`) loads new files into `bronze.weather`, one row per cell and request, all as text.

#### Silver (`silver.weather`)

`build_silver_weather` is incremental like the crash silver:

1. Takes only bronze rows newer than anything already in silver (`_ingested_at`).
2. Explodes the hourly arrays into **one row per cell and UTC hour** (`cell_id`, `time_utc`) and casts values with `try_cast`.
3. Drops hours where every value is null (not yet available).
4. Keeps the newest download for each cell and hour, then `MERGE`s on (`cell_id`, `time_utc`). Revised values replace older ones.

#### Timezone alignment

Crash times are NYC wall-clock time with no timezone; weather is in UTC. `align_times` in `src/gold.py`:

- Rebuilds the wall-clock time from the source text (`crash_date` + `crash_time`), so the result does not depend on the Spark session timezone that was active when silver was built.
- Converts it to UTC with `to_utc_timestamp(..., "America/New_York")`: +5 hours in winter (EST), +4 in summer (EDT). This is `crash_ts_utc`.
- **Which weather hour.** Crashes are joined with weather by place and **the hour the crash happened in**. Open-Meteo stamps precipitation, rain and snowfall at the **end** of the hour they fell in; temperature, humidity, wind and cloud cover are values at that moment. So a crash at 17:30 UTC takes the row stamped 18:00 UTC (`weather_hour_utc`): the rain of 17:00–18:00, the hour of the crash. Hourly data cannot say whether that rain fell before or after 17:30, and the hour the crash is in is the best estimate of "was it raining at the time". It also matches `gold.weather_hourly`, where each hour is counted under its own condition, so crashes per hour of rain are counted consistently. Temperature and wind come from up to 30 minutes after the crash, but change little in that time.
- **Previous hour.** The hour before (row 17:00, entirely before the crash) is joined too, as `condition_prev_hour`, `precipitation_prev_hour`, `snowfall_prev_hour`, `precip_3h_prev_hour`, `roads_wet_prev_hour` and `temperature_2m_prev_hour`. A model that must use only information from before the crash can use these instead.
- **Wet roads after rain.** A crash at 18:30 after rain from 17:00 to 18:00 gets the condition of 18:00–19:00 (for example `dry`), but `precip_3h` covers 16:00–19:00, so `roads_wet` is true: dry weather, wet roads.
- **Daylight saving time.** Two local hours a year cannot be converted exactly, and are marked in `dst_note`:
  - `ambiguous`: on the first Sunday of November 01:00–01:59 happens twice. Spark takes the first (EDT) one; the source cannot tell which was meant.
  - `nonexistent`: on the second Sunday of March 02:00–02:59 does not exist. Spark moves it one hour forward. Such records are most likely entry errors.

  These are tiny shares of the data and are kept; the analysis can exclude them with `dst_note IS NULL`.

#### Choosing each crash's cell

`assign_cells` in `src/gold.py`, recorded in `weather_source`:

| `weather_source` | Rule |
|---|---|
| `coordinates` | Nearest cell to the crash's latitude/longitude |
| `borough` | No coordinates: the borough's home cell |
| `citywide` | Neither: the Manhattan home cell. Weather is strongly correlated across the city, so this is a reasonable fallback, and the column lets the analysis exclude these rows |

Distance uses latitude and longitude scaled by cos(40.7°), because a degree of longitude is about 25% shorter than a degree of latitude at NYC.

### 2.7 Gold layer

#### `gold.weather_hourly`

Every cell and hour from silver with features added. It is small (cells × hours, about 1.8 million rows), so it is rebuilt on every run, which keeps the rolling features right after revisions.

| Column | Meaning |
|---|---|
| `precip_3h`, `precip_24h` | Precipitation over the last 3 / 24 hours (wet roads stay wet after rain stops) |
| `snowfall_24h` | Snowfall over the last 24 hours |
| `temp_change_3h` | Temperature change over the last 3 hours |
| `condition` | One label, first match wins: `snow` (snowfall ≥ 0.1 cm), `heavy_rain` (≥ 4 mm/h), `rain` (≥ 0.2 mm/h), `fog` (humidity ≥ 97% or WMO fog code), `dry` |
| `is_freezing` | Temperature ≤ 0 °C |
| `is_windy` | Gusts ≥ 50 km/h |
| `roads_wet` | At least 0.2 mm in the last 3 hours |
| `time_local` | The hour in NYC time, for reading |

This table is also the **exposure** table: it says how many hours each condition lasted. Crash counts alone mostly reflect how common a condition is (most hours are dry); dividing crashes by hours of the same condition gives crash rates, which is what the risk index compares. The rain threshold is above 0 because reanalysis data contains many hours of trace drizzle (0.1 mm).

#### `gold.crashes_weather`

One row per silver crash (left join: no crash is lost, every silver column is kept), plus:

| Column | Meaning |
|---|---|
| `crash_ts_utc`, `weather_hour_utc`, `dst_note` | Timezone alignment (2.6) |
| `*_prev_hour` | Condition, precipitation, snowfall, 3-hour precipitation, wet roads and temperature of the hour before the crash's hour (2.6) |
| `cell_id`, `weather_source` | Which weather cell and why |
| all weather variables and the `weather_hourly` features | Weather of that cell and hour |
| `hour_of_day`, `day_of_week` | Local time features |
| `has_injury` | At least one person injured or killed (the model target); a missing count is treated as 0 |
| `_crash_ingested_at`, `_weather_ingested_at` | Lineage, also used for incremental updates |

**Incremental update.** The first run builds the table from all of silver. Later runs recompute and `MERGE` (on `collision_id`) only:

- crashes that are new or corrected in silver since the last build (`_ingested_at` newer than the newest `_crash_ingested_at`), and
- crashes at or after the earliest weather hour that changed since the last build. This covers revised recent weather, and the newest crashes, which get their weather once it exists.

If the cell list is ever rebuilt, drop `gold.crashes_weather` so the next run rebuilds it from scratch.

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
5. **Weather:** downloads the last 14 days for all cells, loads them into bronze, merges them into silver, rebuilds `gold.weather_hourly` and updates `gold.crashes_weather` (2.6, 2.7).
6. **Weather quality checks** (2.9). A failure fails the job.
7. **Run log:** one row in `logs.pipeline_runs` with run time, rows downloaded, silver row count and status. It is written last, so it exists only when every step succeeded.

### 2.9 Data quality and monitoring

`src/checks.py` runs on silver after every build and writes each result to `logs.quality_checks`:

| Check | Rule |
|---|---|
| `silver_not_empty` | silver has rows |
| `no_null_ids` | no null `collision_id` |
| `no_duplicate_ids` | each `collision_id` appears once |
| `dates_in_range` | `crash_date` between 2012-07-01 and today |
| `coords_in_nyc` | fewer than 1% of rows with coordinates fall outside NYC |

`src/weather_checks.py` runs after the weather steps and writes to the same table:

| Check | Rule |
|---|---|
| `weather_not_empty` | silver weather has rows |
| `weather_all_cells` | every cell in `weather_cells` has weather |
| `weather_no_duplicates` | one row per cell and hour |
| `weather_no_gaps` | for each cell, every hour between its first and last is present |
| `weather_values_in_range` | temperature -40 to 50 °C, humidity 0–100%, precipitation 0–200 mm/h, gusts 0–250 km/h |
| `join_keeps_all_crashes` | gold has as many rows as silver crashes |
| `join_no_duplicate_ids` | each `collision_id` appears once in gold |
| `join_coverage` | at least 99% of crashes older than a week have weather |

Together with `logs.pipeline_runs` this gives a history of every run: how much data came in, how big silver is, and whether quality held.

### 2.10 Design decisions and limitations

- **Free Edition limits.** Serverless only, a daily compute quota and a limit on concurrent tasks. The daily pipeline is one small task, well inside these limits. Outbound internet is limited to approved domains; both `data.cityofnewyork.us` and `archive-api.open-meteo.com` were tested and work.
- **Incremental by `:updated_at`.** An earlier version re-downloaded the last 30 days every day. That missed corrections to older crashes and filled bronze and quarantine with repeated rows. Filtering on `:updated_at` fixes both. Socrata gives a whole batch of changed rows the same `:updated_at`, so the full timestamp (with milliseconds) is used. A cut-off timestamp would re-download the last batch.
- **Bronze keeps history.** Every version of a crash stays in bronze, so any load can be replayed. Silver holds only the newest.
- **Silver merge.** Silver is merged, not rebuilt, so a daily run touches only the changed rows. To rebuild silver from scratch, drop `silver.crashes` and `silver.crashes_quarantine`, and the next run takes the first-run path.
- **Failed runs.** `logs.pipeline_runs` is written only when a run succeeds; failed runs are visible in the Databricks job run history and in `logs.quality_checks`.
- **No timezone in source.** Crash times are NYC local time without a timezone; this is handled in the weather join (2.6).
- **Weather is per grid cell, not per crash site.** A 7 km cell is an approximation of the conditions at the crash; local showers can be missed. NYC is small and weather is strongly correlated across it, so the error is limited, but the results describe conditions in the area, not at the exact spot.
- **Reanalysis, not station data.** Open-Meteo values are modelled, not measured at a station. They are complete (no missing hours) and consistent over 2012–today, which station data often is not, but they smooth out short heavy showers.
- **No visibility.** The historical API has no visibility, and reanalysis rarely produces fog codes, so fog is approximated by humidity ≥ 97%.
- **Session timezone.** The weather code sets the Spark session timezone to UTC, so all UTC timestamps show as stored.

### 2.11 Dependencies

The pipeline runs on Databricks serverless environment version 6, which already provides packages used, which are listed in `requirements.txt`.

---

## 3. Analysis report

---

## 4. Data product guide

### 4.1 What the product is

The data product turns the analysis into three things an insurer can use every day:

| Component | Question it answers | Notebook | Main output |
|---|---|---|---|
| **Weather Risk Index** | How much more often do crashes happen in a given weather, compared with dry weather at the same place and time? | `notebooks/06_risk_index` | `gold.risk_index` |
| **Injury model** | What is the chance that a crash involves injuries, from time, place and the weather of the hour before? | `notebooks/07_injury_model` | `gold.injury_predictions`, registered model `workspace.default.injury_model` |
| **AI/BI dashboard** | One place to see the data, the risk index and the model | `dashboard/NYC Weather Risk Index.lvdash.json` | Published Databricks dashboard |

The index measures **frequency** (how many crashes), the model measures **severity** (will a crash have injuries). Together they cover both parts of expected claims cost.

**Built on top of gold.** Both notebooks only read existing gold tables (`gold.crashes_weather`, `gold.weather_hourly`) and write their own tables. They do not change `src/`, notebooks 01–05 or the daily job, so the core pipeline cannot be broken by them.

**New objects:**

```
nyc_weather_risk.gold
├── borough_hourly            (06: exposure per borough and hour)
├── risk_index                (06: the Weather Risk Index)
├── injury_predictions        (07: test-period predictions)
├── model_metrics             (07: metrics of every candidate and the naive baseline)
├── model_lift                (07: lift by prediction decile)
└── model_feature_importance  (07: permutation importance)

workspace.default.injury_model   (MLflow registered model, alias "champion")
```

| File | What it does |
|---|---|
| `notebooks/06_risk_index` | Builds the exposure table and the Weather Risk Index |
| `notebooks/07_injury_model` | Trains, evaluates, registers the injury model and writes the model tables |
| `dashboard/NYC Weather Risk Index.lvdash.json` | The dashboard (importable into any Databricks workspace) |
| `dashboard/dashboard_datasets.sql` | SQL of every dashboard dataset |
| `dashboard/dashboard_spec.md` | Widget list and the Genie prompts used to build the widgets |

---

### 4.2 Weather Risk Index (`06_risk_index`)

#### What the index means

The index is a **rate ratio**: crashes per hour in a given weather, divided by crashes per hour in **dry** weather **in the same borough, year, month, day of week and hour**.

| Value | Meaning |
|---|---|
| 1.00 | Same risk as dry weather (dry is the reference, so it is always 1) |
| above 1 | Higher risk: 1.22 means 22% more crashes per hour than in dry weather |
| below 1 | Lower risk: 0.86 means 14% fewer |

The index can in theory be anything from 0 upward. On NYC data it lies between about 0.8 and 1.4.

Comparing inside the same strata removes the effect of season and traffic. Without it, fog looks protective (raw `RR` 0.62) only because it happens mostly at night (section 3.4).

#### Exposure table: `gold.borough_hourly`

One row per borough and weather hour. Weather comes from the borough's **home cell** (`silver.weather_cells`), because the index needs weather for every hour, including hours with no crashes.

| Column | Meaning |
|---|---|
| `borough`, `weather_hour_utc`, `hour_start_local` | Borough and hour |
| `condition` | Weather condition of that hour in the home cell |
| `year`, `month`, `dow`, `hour_local` | Strata used for the comparison |
| `time_of_day` | `1 Night 00-06`, `2 Morning rush 06-10`, `3 Midday 10-16`, `4 Evening rush 16-20`, `5 Evening 20-24` |
| `crashes`, `injury_crashes` | Crashes and crashes with injuries in that borough and hour |

Crashes recorded at exactly 00:00 are left out, because that time is often a placeholder for "unknown" (section 3.3).

#### Index table: `gold.risk_index`

One row per borough (or `ALL NYC`), time of day (or `0 All day`) and weather condition.

| Column | Meaning |
|---|---|
| `borough`, `time_of_day`, `condition` | The combination |
| `hours`, `crashes`, `injury_crashes` | Exposure and counts |
| `frequency_index` (+ `_low`, `_high`) | Rate ratio for **all crashes**, with 95% interval |
| `injury_risk_index` (+ `_low`, `_high`) | Rate ratio for **crashes with injuries**, with 95% interval |
| `severity_index` | `injury_risk_index / frequency_index`: are crashes in this weather heavier (>1) or lighter (<1)? |
| `low_exposure` | True if fewer than 100 hours or fewer than 30 crashes: the value is unstable, do not draw conclusions from it |

**Method.** Mantel–Haenszel rate ratio over strata (borough × year × month × day of week × hour), each bad-weather hour compared with dry hours of the same stratum. The 95% interval uses the Greenland–Robins variance. This is the same idea as the adjusted analysis in section 3.2, with borough added to the strata so the index can be shown per borough.

#### Results (all NYC, all day)

| Condition | Injury crashes per hour vs dry | 95% interval |
|---|---|---|
| Heavy rain | +22% | 16–28% |
| Snow | +14% | 11–18% |
| Rain | +11% | 10–12% |
| Fog | +5% | 2–8% |

For **all** crashes, snow gives the largest increase (about +23%), but injury crashes rise less, so snow crashes are lighter (`severity_index` below 1). This matches the EDA (section 3.4).

The effect depends on time of day: heavy rain at night gives 1.36 and in the morning rush 1.31, rain in the evening gives 1.30, while fog at midday is 0.86.

#### How an insurer can use it

1. **Pricing per trip or per hour.** Use the index as a weather factor on the base crash frequency, for example a trip in heavy rain at night × 1.36. This fits telematics and pay-per-mile products.
2. **Day-ahead workload.** Multiply the usual number of claims by the index for tomorrow's forecast to plan call-centre, adjuster and towing capacity.
3. **Reserves.** A snowy or rainy season explains higher claims and helps set reserves.
4. **Prevention.** Warn customers before high-risk hours ("heavy rain tonight, +36% crash risk").
5. **Borough view.** Compare where weather matters most for underwriting.

#### Limitations

- **Relative, not absolute.** There is no traffic volume or mileage. If fewer people drive in snow, the real risk per trip is even higher than the index shows.
- **Frequency, not cost.** There are no claim amounts.
- **Intervals may be too narrow.** The Greenland–Robins interval treats hours as independent; the EDA found formula intervals 1.5–6 times narrower than block-bootstrap ones (section 3.2). Treat small differences with care.
- Home-cell weather is an approximation of weather in the whole borough (section 2.10).

---

### 4.3 Injury model (`07_injury_model`)

#### Task

Predict the probability that a crash involves at least one injured or killed person (`has_injury`), using only what is known **before** the crash: time, place and the weather of the previous hour.

#### Data

Input: `gold.crashes_weather`. Filters:

- crashes from **2021-01-01** (the injury share changed after the 2020 recording change, section 3.3);
- older than 7 days (recent records are still being completed);
- `dst_note IS NULL`;
- crash time not `00:00`;
- weather of the previous hour present.

If `gold.crashes_weather` is missing or empty, the notebook stops in the first cell and writes nothing.

#### Features (16)

| Group | Feature | Meaning |
|---|---|---|
| Time | `hour_of_day` | Hour of day |
| Time | `day_of_week` | Day of week |
| Time | `month` | Month |
| Weather | `temperature_2m_prev_hour` | Temperature, °C |
| Weather | `precip_3h_prev_hour` | Precipitation over 3 hours, mm |
| Weather | `snowfall_prev_hour` | Snowfall, cm |
| Weather | `temp_change_3h_prev_hour` | Temperature change over 3 hours, °C (from `gold.weather_hourly`, shifted by one hour) |
| Weather | `condition_prev_hour` | dry, rain, heavy rain, snow, fog |
| Weather | `is_hot` | Temperature ≥ 25 °C |
| Weather | `is_temp_jump` | Temperature changed by 3 °C or more in 3 hours |
| Place | `borough` | Borough |
| Place | `cell_id` | Weather grid cell |
| Place | `road_type` | From the street name: highway, avenue, boulevard, bridge/tunnel, street, unknown |
| Place | `at_intersection` | Cross street is filled |
| Place | `off_street` | Crash off the street (parking lot, yard) |
| Place | `area_injury_rate` | Smoothed injury share in a ~500 m square, computed out-of-fold on training data only |

Not used, following section 3.6: `year` (recording artefact), all post-crash fields (injury counts, causes, vehicles), weather of the crash hour (leakage), and one column of each duplicate pair.

#### Split and candidates

| Part | Period | Use |
|---|---|---|
| Train | 2021–2022 | Fit candidates |
| Validation | 2023 | Pick the best candidate by ROC AUC |
| Test | 2024 → one week ago | Final evaluation, month by month |

Candidates (scikit-learn pipelines): `DummyClassifier`, `LogisticRegression` (one-hot categories), `HistGradientBoostingClassifier` (native categorical support). Each is an MLflow run in `/Users/<user>/nyc_injury_model`. The winner is refitted on train + validation (2021–2023).

#### Level recalibration

The injury share keeps rising (36.5% in train, 44.2% in test). The model ranks crashes well but would under-predict the level. So a single log-odds shift is added (`ShiftedModel`) so that the average prediction equals the injury share of the **last 3 months**. On the test set each month gets the shift computed from the 3 months before it (walk-forward), so nothing from the future is used. The shift changes only the level, not the ranking (AUC).

The **naive baseline** gets the same help: for each month it predicts the injury share of the previous 3 months for every crash. So the gap between the model and the baseline comes from the features, not from the recalibration.

#### Results (test 2024+)

| Metric | Model | Naive | Better |
|---|---|---|---|
| ROC AUC | 0.638 | 0.515 | higher |
| PR AUC | 0.558 | 0.456 | higher |
| Brier score | 0.232 | 0.247 | lower |
| Log loss | 0.656 | 0.686 | lower |
| Accuracy (threshold 0.5) | 60.3% | 55.8% | higher |

AUC 0.64 is moderate. The data has no speed, vehicle type, seat belts or driver age, which drive severity most. The model is meant as a relative signal, not a prediction for a single policy.

**What the model relies on** (permutation importance on the test set): `off_street` is first, then area injury share (0.025), road type (0.023), hour of day (0.017), weather cell (0.008), borough (0.005), month (0.004). Weather features are last: temperature 0.004, temperature change 0.001, precipitation 0.001.

**Conclusion:** weather drives how **often** crashes happen (the index), but adds little to how **severe** a single crash is. Place matters most, then time of day. This agrees with section 3.4 (Cramér's V: time and place far above weather).

#### Output tables

| Table | Contents |
|---|---|
| `gold.injury_predictions` | Every test crash with predicted probability, actual label and its features (borough, hour, condition) |
| `gold.model_metrics` | Metrics of each candidate on validation and test, plus `dummy_prior` (naive) rows |
| `gold.model_lift` | Actual injury share and lift by prediction decile |
| `gold.model_feature_importance` | Permutation importance per feature |

#### Using the registered model

```python
import mlflow
model = mlflow.pyfunc.load_model("models:/workspace.default.injury_model@champion")
proba = model.predict(features_df)   # probability of injury, one value per crash
```

The model is registered in `workspace.default`, because Free Edition gives no `CREATE MODEL` permission on `nyc_weather_risk.gold`. If registration fails, the notebook still logs the model in MLflow and prints its run URI.

#### Limitations

- **Place features come from the police report.** `off_street`, `at_intersection` and `road_type` are taken from the address fields of the NYPD record. How officers fill these fields may itself relate to injuries, so part of their strength can be a reporting artefact.
- **Recording changes.** Recalibration follows a slow drift; a new sharp change in recording rules would need retraining.
- **Reanalysis weather per grid cell** (section 2.10): local ice or puddles on a given street are not in the data.

---

### 4.4 Dashboard

**Where.** Databricks → Dashboards → *NYC Weather Risk Index* ([published version](https://dbc-7c666cbf-a1bb.cloud.databricks.com/dashboardsv3/01f1f319a47a16ce8a1e4d204d5b780b/published)). Source: `dashboard/NYC Weather Risk Index.lvdash.json`; to recreate it in another workspace use Dashboards → Create → Import dashboard from file.

All datasets are SQL queries over gold tables (`dashboard/dashboard_datasets.sql`). Widgets were generated with Genie from the prompts in `dashboard/dashboard_spec.md` and then adjusted by hand.

#### Page 1: Data overview

| Widget | What it shows |
|---|---|
| KPIs | Total crashes, injury share, last day in the data |
| Crashes by month / by year | Trend; the current, incomplete month is left out |
| Crash map | Where crashes concentrate |
| Hour × day of week | Morning and evening peaks on weekdays, nights at weekends |
| Top contributing factors | Main causes from police reports |
| Data quality, pipeline runs | Results of `logs.quality_checks` and `logs.pipeline_runs` |

#### Page 2: Weather risk analysis

| Widget | What it shows |
|---|---|
| Citywide risk index | Index per condition with 95% intervals |
| Weather × time of day heatmap | Index per condition and time of day; **borough filter** (default ALL NYC) |
| Risk by borough, road users | Effect of weather per borough and for drivers, pedestrians, cyclists |
| Risk calculator | Pick borough, condition and time of day → index for that combination |

#### Page 3: Injury model

| Widget | What it shows |
|---|---|
| Model vs naive baseline | Test metrics side by side |
| ROC curve | Model against random guessing (the diagonal) |
| Lift by decile | Injury share in each prediction decile against the average |
| Feature importance | What the model relies on |
| Prediction distribution | Spread of predicted probabilities |
| Predicted vs actual by hour / by weather | The model reproduces the real pattern: lowest injury share at night, highest at 18–20 h |

#### Refresh

- **Page 1** reads `gold.crashes_weather` and the logs directly, so it is up to date after every daily run.
- **Pages 2 and 3** read the tables of 06 and 07, which are not part of the daily job. Re-run `06_risk_index` and `07_injury_model` to refresh them (for example monthly, which also updates the model's recalibration).

#### Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Risk calculator is empty for a combination | Too few hours or crashes (`low_exposure`), or no matching dry strata | Use `ALL NYC` or a wider time of day; empty is better than an unreliable number |
| A widget shows "dashboard variable unavailable" | Genie created a calculated field instead of using a column | Replace it with the plain dataset column |
| A filter has no effect | Filter is bound to a different dataset | Bind it to the dataset of that widget (for the heatmap: `risk_heatmap.borough`) |
| Pages 2–3 look outdated | 06/07 were not re-run | Run `06_risk_index`, then `07_injury_model` |

---

### 4.5 How to run

1. Make sure the pipeline has run at least once, so `gold.crashes_weather`, `gold.weather_hourly` and `silver.weather_cells` exist.
2. Run `notebooks/06_risk_index` top to bottom (a few minutes on serverless). The last cells print check queries: the dry row is always 1.00 and every index has an interval.
3. Run `notebooks/07_injury_model` top to bottom. It logs every candidate to MLflow, registers the winner as `workspace.default.injury_model@champion`, writes the four model tables and finishes with a test prediction from the registered model.
4. Open the dashboard and press **Refresh**.

Both notebooks can be added to the daily job as extra tasks after `04_daily`, or scheduled separately (monthly is enough for the model).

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