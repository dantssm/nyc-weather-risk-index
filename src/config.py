"""Shared names and settings for the pipeline."""
CATALOG = "nyc_weather_risk"
LANDING = f"/Volumes/{CATALOG}/bronze/landing"

SOCRATA_BASE = "https://data.cityofnewyork.us/resource/{}.json"
DATASETS = {
    "crashes": "h9gi-nx95",
}
PAGE_SIZE = 50_000
# Weather (Open-Meteo Historical Weather API)
NYC_TZ = "America/New_York"
OPEN_METEO_URL = "https://archive-api.open-meteo.com/v1/archive"
# 10 variables: more than 10 makes every request count as more than one API call.
WEATHER_VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "rain", "snowfall",
                "snow_depth", "weather_code", "cloud_cover", "wind_speed_10m", "wind_gusts_10m"]
WEATHER_START = "2012-07-01"           # first crash in the dataset
NYC_BOX = (40.49, 40.92, -74.26, -73.69)  # lat_min, lat_max, lon_min, lon_max
CANDIDATE_STEP = 0.035                 # half the model grid spacing, so no cell is skipped
MIN_CRASHES_PER_CELL = 500             # cells with fewer crashes (water, New Jersey) are not downloaded
DAILY_LOOKBACK_DAYS = 14               # recent days are preliminary and get revised, so re-download them
CALLS_PER_HOUR = 4_000                 # stay under the free limit of 5,000 calls per hour
