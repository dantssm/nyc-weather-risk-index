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

![Architecture diagram](architecture.drawio.png)

*Figure 1. Data flow from the two APIs through landing, bronze, silver and gold to the analytics layer. A daily Databricks job runs every step at 6 AM New York time.*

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

## 3. Analysis report
 
The analysis is in `notebooks/EDA_Short_Weather_Risk_Index_EN.ipynb` (a rendered copy with outputs is in `notebooks/EDA_Short_Weather_Risk_Index_EN.html`). It answers the main question and supporting questions 1 and 2, and prepares the ground for question 3, which the model notebook (`07_injury_model`) answers. Figures are in `docs/figures/`.
 
### 3.1 Inputs and analysis set
 
| Input | Used for |
|---|---|
| `gold.crashes_weather` | Crashes with weather: 2,310,417 rows, 1 July 2012 to 2 December 2026, 65 columns |
| `gold.weather_hourly` | **Exposure**: how many cell-hours each weather condition lasted (2,275,794 cell-hours) |
| `silver.weather_cells` | Each borough's home cell (borough comparison) |
| `silver.crashes_quarantine` | Checked for rejected rows (0 at the time of the analysis) |
 
**Analysis set.** 2,106,377 crashes (91.2%) are used. Three kinds of rows are left out: crashes flagged in `dst_note` (ambiguous or non-existent local hour), crashes with no weather condition, and crashes with `weather_source = 'citywide'` (no coordinates and no borough, so their weather is not tied to a place). About 204 thousand rows are dropped, almost all of them `citywide`. Crashes located by `borough` home cell are kept.
 
**Minimum group size.** With $N$ crashes the relative error of a rate is about $1/\sqrt{N}$, so a group needs at least 100 crashes (about 10% error). At the average rate of 926 crashes per 1000 cell-hours this means 109 hours of exposure. Smaller groups are not shown.
 
### 3.2 Method
 
| Step | What it does |
|---|---|
| **Rate and relative risk** | Crashes per 1000 cell-hours of each condition, divided by the rate in dry weather (`RR`). Interval from the Poisson approximation of the log ratio. Counts alone are not compared, because most hours are dry |
| **Severity** | Share of crashes with injuries (`has_injury`) with Wilson interval; severity ratio against dry weather; chi-square test and Cramér's V for the strength of association |
| **Adjustment for time** | Mantel-Haenszel `RR` within strata of year, month, hour and weekend/weekday, for all crashes and for injury crashes only; Mantel-Haenszel odds ratio (`StratifiedTable`) within strata of year, hour and borough for severity |
| **Uncertainty** | Block bootstrap: each calendar month is one block, 1000 resamples with replacement, 2.5th and 97.5th percentiles. The formula-based intervals treat every hour as independent and came out 1.5 to 6 times too narrow, so the bootstrap intervals are the ones reported |
| **Boroughs** | Weather belongs to grid cells, so only crashes in the borough's home cell are compared with the hours of the same cell |
| **Robustness** | The main estimates are repeated for 2012-2019, for 2021-2026 and without crashes whose minute is `:00` |
| **Feature screening** | Cramér's V (categorical), Mann-Whitney AUC (numeric), Spearman correlation between weather variables |
 
### 3.3 Data quality findings
 
| Finding | Evidence | How it is handled |
|---|---|---|
| **Recording changed after 2020** | Crashes with injuries stay at 37-46 thousand a year, while crashes without injuries fall from 166 thousand (2019) to 72 thousand (2021) and 48 thousand (2025). The injury share rises from 20% to 45% | All main estimates are computed within a year; results are repeated for two periods; `year` is not recommended as a feature |
| **Rounded crash times** | Minute `:00` holds 19% of records instead of 1.7%, and 32.5% of the records at hour 0, so many "midnight" crashes have unknown time | Only the hour is used; no conclusions about single night hours; estimates repeated without `:00` records |
| **Coverage changes in steps** | No coordinates: 15-16% before 2016, 3% in 2025-2026. No borough: 23-38% in 2012-2024, 8% in 2025, 3% in 2026 | Borough comparisons are made with care; `citywide` rows are excluded |
| **Weather looks plausible** | Temperature -22 to +41 °C, gusts up to 136 km/h, precipitation up to 35 mm/h; the share of fog hours peaks at dawn (7.3% at 5 a.m.) and is 0.1-0.2% around noon | No change needed |
 
![Crashes by year with and without injury, and the injury share](figures/01_recording_change_after_2020.png)
 
*Figure 2. Injury crashes stay level while crashes without injuries disappear after 2020, so the injury share rises without a real change in risk.*
 
### 3.4 Results
 
**Condition mix.** Dry weather is 85.7% of hours and 85.6% of crashes; rain 9.9% of hours and 10.8% of crashes; fog 2.7% and 1.6%; snow 1.2% and 1.5%; heavy rain 0.5% and 0.5%.
 
**Raw against adjusted.** Raw rates are misleading because weather is mixed with time of day and season. Fog is the clearest case: it looks protective (`RR` 0.62) only because it occurs mostly at night, when there are few cars. Inside the same hour, weekday, month and year its `RR` is 1.01.
 
![Crude and adjusted relative risk](figures/02_crude_vs_adjusted_RR.png)
 
*Figure 3. Raw (light) and time-adjusted (dark) relative risk against dry weather, for all crashes and for crashes with injuries.*
 
**Main result (time-adjusted, block-bootstrap 95% intervals).**
 
| Condition | Crashes per hour, `RR` | Injury crashes per hour, `RR` | Chance of injury in a crash, `OR` |
|---|---|---|---|
| Rain | 1.05 (1.04-1.07) | 1.10 (1.08-1.13) | 1.08 (1.07-1.10) |
| Heavy rain | 1.14 (1.09-1.19) | 1.20 (1.12-1.28) | 1.14 (1.08-1.19) |
| Snow | 1.20 (1.11-1.29) | 1.11 (1.03-1.20) | 0.80 (0.77-0.82) |
| Fog | 1.01 (0.99-1.04) | 1.03 (1.00-1.06) | 1.03 (1.00-1.06) |
 
The `OR` column uses the formula-based interval, which is somewhat too narrow.
 
![Adjusted relative risk with bootstrap intervals](figures/03_adjusted_RR_bootstrap_intervals.png)
 
*Figure 4. Time-adjusted relative risk with block-bootstrap intervals. Heavy rain raises injury crashes the most; fog has no effect.*
 
**What the numbers say.**
 
- Rain and especially heavy rain raise injury crashes more than all crashes. Snow raises the number of crashes but they are milder: the injury share is 19.4% in snow against 25.4% in dry weather.
- Injury share by condition: dry 25.4%, rain 26.2%, fog 28.3%, heavy rain 30.3%, snow 19.4%. The association between condition and injury is statistically certain but very weak (Cramér's V = 0.021).
- **Dose-response, adjusted.** Precipitation: +4% at 0.2-1 mm/h, +13% at 1-4 mm/h, +12% above 4 mm/h (the risk rises, then levels off). Snow: 1.13 when light, 1.32 when moderate, 1.26 when heavy.
- **Temperature.** Heat is the clearest temperature effect: +13% at 25 °C, +25% at 30 °C, +37% at 35 °C (the last on 158 strata). Cool and cold weather differ little from 20 °C. A change of 3 °C or more in three hours adds 5% (cooling) or 8% (warming).
- **No effect after adjustment:** wind (raw +11% becomes 0.99), frost and humidity (raw effects shrink to +3% and +7%, the latter looking like a fog marker).
- **Wet roads.** Raw rate is 6.5% higher on roads that are wet after rain, in hours labelled dry. This is the raw value, not adjusted for time.
 
![Strength of association with injury](figures/04_strength_of_association_with_injury.png)
 
*Figure 5. Cramér's V of each factor against "crash has injuries". Time and place matter much more than weather.*
 
**Time and place matter more than weather.** Ranked by Cramér's V: year 0.22 (a recording artefact), hour of day 0.07, borough 0.06, temperature bin 0.04, weather condition 0.02, precipitation 0.01, day of week 0.008.
 
**By hour of day.** The crash rate is lowest at 3 a.m. (about 300 per 1000 cell-hours), rises sharply at 7-8 a.m. and peaks at 4-5 p.m. (1500-2000). The injury share is highest at night (28-31%) and lowest in the morning and during the day (20-23%).
 
**By borough.** Manhattan has the lowest injury share (20.3%), Brooklyn (27.5%) and the Bronx (27.0%) the highest. The order of conditions by severity is the same in all boroughs and periods: snow mildest, heavy rain most severe. Rain raises the crash rate by a similar amount everywhere (+5% in the Bronx to +12% in Manhattan); the effect of snow varies most (+4% in Manhattan to +34% in Queens; Staten Island +81% but on small groups); fog is about 0.56-0.62 raw in every borough, which points to a common cause (time of day), not to boroughs.
 
**By season.** Rain: +14% in winter, +12% in autumn, +10% in summer, +4% in spring. Snow: +21% in winter, +33% in spring, about doubled in autumn, when snowfall is rare. The direction of effects is stable across years, the size is not.
 
![Injury share by hour of day, borough and year](figures/05_injury_share_by_hour_borough_year.png)
 
*Figure 6. Injury share by hour of day, borough and year.*
 
![Effect of weather by borough](figures/06_effect_by_borough.png)
 
*Figure 7. Relative risk against dry weather inside each borough's home cell.*
 
### 3.5 Robustness
 
The conclusions were checked against the two distortions from 3.3. Relative risk for all crashes (time-adjusted):
 
| Condition | Main | 2012-2019 | 2021-2026 | Without minute `:00` |
|---|---|---|---|---|
| Rain | 1.053 | 1.057 | 1.042 | 1.058 |
| Fog | 1.011 | 1.005 | 1.013 | 1.014 |
| Snow | 1.201 | 1.211 | 1.091 | 1.184 |
| Heavy rain | 1.136 | 1.152 | 1.116 | 1.145 |
 
- Removing minute `:00` changes almost nothing, so rounded times do not distort the result.
- The direction of every effect holds in both periods. Effects are weaker after 2020, which is expected: small crashes left the registry, so the share of severe crashes in the data rose.
- **Snow is the one unstable result.** Snow always raises the crash rate, but its effect on severity depends on the period: injury crashes `RR` 1.17 before 2020 and 0.96 after; chance of injury `OR` 0.85 and 0.68.
- Fog stays within 3% of 1 in both periods.
 
![Robustness checks](figures/07_robustness_checks.png)
 
*Figure 8. Main estimate, two recording periods, and the estimate without minute `:00`.*
 
### 3.6 What this means for the model and the dashboard
 
- **Main signal** comes from time and place; weather adds a small correction. The most useful weather features are heavy rain, snow, heat, sharp temperature change and precipitation over the last hours.
- **Year** should not be used as a feature: it mostly reflects the change in recording.
- **Duplicates:** `precipitation` and `precip_3h` (Spearman 0.85), `wind_speed_10m` and `wind_gusts_10m` (0.90). One of each pair is enough.
- **Leakage:** columns `*_prev_hour` describe the weather before the crash; use them for prediction before the event.
- **Evaluation:** split by time, not at random, and compare with the naive accuracy of the same period. The injury share is 19.5% before 2020 (naive accuracy 80.5%) and 40.8% after (59.2%); over the whole analysis set it is 25.5% (74.5%), which would be misleading.
- **Used by the other parts.** The model notebook (`07_injury_model`) follows these points: no `year`, `*_prev_hour` weather, one column from each duplicate pair, and a split by time. The risk index (`06_risk_index`) applies the same stratified comparison with dry weather.
 
![Adjusted dose-response](figures/08_adjusted_dose_response.png)
 
*Figure 9. Raw (grey) and time-adjusted (colour) relative risk by bins of precipitation, snowfall, gusts, temperature, temperature change and humidity.*
 
### 3.7 Limitations
 
- Only police-reported crashes are used: no traffic volume, speed or claims. "Fewer crashes per hour" can mean "fewer cars", so the results do not show a safest time to drive and are not prices. Everything found is an association, not a cause.
- The change in recording after 2020 distorts severity comparisons between years, and crash times are partly rounded. The main results survive both checks, except severity in snow.
- Weather is a reanalysis on a grid of about 7 km, not a station, and an hourly value does not say when in the hour it rained.
- Fog is defined by humidity of 97% or more (or the WMO fog code), so "fog adds nothing" applies to this definition, and fog results deserve the least trust.
- The borough comparison uses only home-cell crashes (about 40% of the data), and the share of records without a borough changed strongly over the years.
- On millions of rows nearly every p-value is tiny, so effect sizes and bootstrap intervals matter, not p-values. Small groups (heavy rain and snow in some boroughs) have wide intervals.
 
### 3.8 How to reproduce
 
1. Run the pipeline through `05_weather_initial` (or let the daily job run), so that `gold.crashes_weather`, `gold.weather_hourly` and `silver.weather_cells` exist.
2. Open `notebooks/EDA_Short_Weather_Risk_Index_EN.ipynb` in Databricks and run it from top to bottom. The first cell installs `statsmodels`. The last sections use variables from the earlier ones, so the cells must run in order.
3. The numbers in this section come from the run on data up to 2 December 2026. The daily job adds data, so a later run gives slightly different values.
 
---
 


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
