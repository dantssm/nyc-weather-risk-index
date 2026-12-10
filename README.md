# Weather Risk Index for Motor Insurance in NYC

A Big Data course project (Track 1: Data Engineering, Analytics & ML). We combine NYC police crash records with hourly historical weather to show under which weather conditions, at which times of day and in which boroughs crashes with injuries are more frequent and more severe.

The pipeline runs on Databricks Free Edition and stores everything as Delta tables in Unity Catalog, in medallion layers (landing, bronze, silver, gold). A scheduled job loads new data every day.

Full documentation: [docs/documentation.md](docs/documentation.md). Who did what: [docs/responsibilities.md](docs/responsibilities.md). Presentation: [Canva](https://canva.link/7eqn4ikocnu14wf).

## Repository

```
src/
  config.py           shared settings
  ingest/socrata.py   NYC Open Data download
  bronze.py           landing files -> bronze (Auto Loader)
  silver.py           bronze -> silver + quarantine
  checks.py           data quality checks
  ingest/open_meteo.py  Open-Meteo weather download
  weather.py          weather cells, silver weather, gold weather features
  gold.py             timezone alignment + crash-weather join
  weather_checks.py   weather and join quality checks
notebooks/
  databricks_setup.py catalog, schemas, volume, permissions
  01_initial_load.py  full history download
  02_bronze.py        first bronze load
  03_silver.py        first silver build
  04_daily.py         daily job
  05_weather_initial.py  weather cells, weather history, first join
  06_risk_index.ipynb    Weather Risk Index tables
  07_injury_model.ipynb  injury model (MLflow) and its result tables
  EDA_Short_Weather_Risk_Index_EN.html  analysis and statistical tests (rendered)
dashboard/
  NYC Weather Risk Index.lvdash.json  Databricks dashboard
  dashboard_datasets.sql              dashboard queries
docs/
  documentation.md      full documentation
  architecture.drawio.png  architecture diagram
  proposal.pdf          project proposal
  responsibilities.md   who did what
databricks.yml        the scheduled job as code
requirements.txt      Python packages
```

## How to run

1. Import the repository into a Databricks workspace (Git folder).
2. Run `notebooks/databricks_setup.py` once to create the catalog, schemas, volume and permissions.
3. Run `01_initial_load`, `02_bronze`, `03_silver` and `05_weather_initial` once, in that order (`05` takes about 80 minutes because of the weather API limit, and can be re-run if it stops).
4. Run `06_risk_index` and `07_injury_model` once to build the risk index and train the model.
5. Import `dashboard/NYC Weather Risk Index.lvdash.json` as a Databricks dashboard.
6. Deploy the daily job: `databricks bundle deploy`. It runs `04_daily` and then `06_risk_index` every day at 06:00 New York time from the `main` branch.

## Data sources

- [NYC Motor Vehicle Collisions - Crashes](https://data.cityofnewyork.us/Public-Safety/Motor-Vehicle-Collisions-Crashes/h9gi-nx95), NYPD, NYC Open Data
- [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api), CC BY 4.0

## Use of AI

We used AI assistants (Claude) for code review, debugging and editing the documentation. The team checked all code and results and ran them on Databricks.
