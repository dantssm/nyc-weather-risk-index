"""Weather grid cells, silver weather and the hourly weather features in gold."""

import math
from functools import reduce
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window, functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType
import datetime as dt
from src.config import (CATALOG, NYC_BOX, CANDIDATE_STEP, MIN_CRASHES_PER_CELL, NYC_TZ, WEATHER_VARS,
                        WEATHER_START, DAILY_LOOKBACK_DAYS)
from src.ingest.open_meteo import fetch, download_history, download_recent

# Thresholds for the weather condition labels (Open-Meteo units: mm, cm, km/h, %).
RAIN_MM, HEAVY_RAIN_MM, SNOW_CM, FOG_HUMIDITY, WINDY_GUSTS_KMH = 0.2, 4.0, 0.1, 97, 50
LON_SCALE = math.cos(math.radians(40.7))   # a degree of longitude is shorter than a degree of latitude at NYC


def utc_session(spark) -> None:
    """All weather timestamps are UTC. With a UTC session they show as stored and no DST shifts can creep in."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")


# ---------- grid cells ----------

def nearest_cell(df: DataFrame, cells: DataFrame, key: str) -> DataFrame:
    """Add `cell_id`: the closest weather cell to each row's latitude/longitude. Rows without coordinates get null."""
    c = cells.select("cell_id", F.col("lat").alias("_clat"), F.col("lon").alias("_clon"))
    dist = (F.col("latitude") - F.col("_clat")) ** 2 + ((F.col("longitude") - F.col("_clon")) * LON_SCALE) ** 2
    best = (df.filter(F.col("latitude").isNotNull()).select(key, "latitude", "longitude")
              .crossJoin(F.broadcast(c))
              .groupBy(key).agg(F.min_by("cell_id", dist).alias("cell_id")))
    return df.join(best, key, "left")


def discover_cells(spark) -> DataFrame:
    """Find the model grid cells that cover NYC and save them to silver.weather_cells.

    Open-Meteo snaps any point to the nearest cell of its ~7 km grid. We send a dense set of points
    over the NYC box (one cheap request for a single day), keep the distinct cells, and then keep only
    cells that are the nearest cell for at least MIN_CRASHES_PER_CELL crashes. This drops cells over
    water and New Jersey. Each borough also gets a 'home cell' for crashes that have a borough but no
    coordinates."""
    lat_min, lat_max, lon_min, lon_max = NYC_BOX
    n_lat = int((lat_max - lat_min) / CANDIDATE_STEP) + 1
    n_lon = int((lon_max - lon_min) / CANDIDATE_STEP) + 1
    points = [(lat_min + i * CANDIDATE_STEP, lon_min + j * CANDIDATE_STEP) for i in range(n_lat) for j in range(n_lon)]

    found = {}
    for k in range(0, len(points), 50):
        chunk = points[k:k + 50]
        rows = fetch([p[0] for p in chunk], [p[1] for p in chunk], "2024-07-01", "2024-07-01", hourly=["temperature_2m"])
        for p, row in zip(chunk, rows):
            cid = f"{row['latitude']:.4f},{row['longitude']:.4f}"
            # Keep the point that found the cell: near the coast, a cell's own centre can snap to a neighbour.
            found.setdefault(cid, (cid, float(row["latitude"]), float(row["longitude"]), float(row["elevation"]),
                                   round(p[0], 4), round(p[1], 4)))
    print(f"{len(points)} points fall into {len(found)} grid cells")
    cells = spark.createDataFrame(list(found.values()), "cell_id string, lat double, lon double, elevation double, req_lat double, req_lon double")

    crashes = nearest_cell(spark.table(f"{CATALOG}.silver.crashes"), cells, "collision_id")
    counts = crashes.filter(F.col("cell_id").isNotNull()).groupBy("cell_id").agg(F.count("*").alias("crashes"))
    keep = cells.join(counts, "cell_id").filter(F.col("crashes") >= MIN_CRASHES_PER_CELL)

    # Re-assign crashes to the kept cells only, then pick each borough's busiest cell.
    by_borough = (nearest_cell(spark.table(f"{CATALOG}.silver.crashes").filter(F.col("borough").isNotNull()),
                               keep, "collision_id")
                  .filter(F.col("cell_id").isNotNull())
                  .groupBy("borough", "cell_id").count())
    home = (by_borough.withColumn("_rn", F.row_number().over(Window.partitionBy("borough").orderBy(F.desc("count"))))
                      .filter("_rn = 1").select("borough", F.col("cell_id").alias("home_cell")))

    result = (keep.join(home.groupBy(F.col("home_cell").alias("cell_id"))
                            .agg(F.array_sort(F.collect_list("borough")).alias("home_of_boroughs")),
                        "cell_id", "left")
                  .orderBy("lat", "lon"))
    result.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.silver.weather_cells")
    print(f"kept {result.count()} cells with at least {MIN_CRASHES_PER_CELL:,} crashes")
    return result


def load_cells(spark) -> list[dict]:
    """The kept cells as plain dicts, ready for the downloader."""
    return [r.asDict() for r in spark.table(f"{CATALOG}.silver.weather_cells").select("cell_id", "lat", "lon", "req_lat", "req_lon").collect()]


def download_initial(spark) -> int:
    """Full weather history for the kept cells, from the first crash until yesterday (resumable)."""
    end = (dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=1)).isoformat()
    return download_history(load_cells(spark), WEATHER_START, end)


def download_daily(spark) -> int:
    """Re-download the last DAILY_LOOKBACK_DAYS days (recent values are preliminary and get revised).
    If the job has not run for longer than that, start from the last day in silver so no gap appears."""
    today = dt.datetime.now(dt.timezone.utc).date()
    last = spark.table(f"{CATALOG}.silver.weather").agg(F.max("time_utc")).first()[0]
    start = today - dt.timedelta(days=DAILY_LOOKBACK_DAYS)
    if last is not None and last.date() < start:
        start = last.date()
    return download_recent(load_cells(spark), start.isoformat(), today.isoformat())


# ---------- silver ----------

HOURLY_SCHEMA = StructType([StructField(c, ArrayType(StringType())) for c in ["time"] + WEATHER_VARS])


def explode_hourly(df: DataFrame) -> DataFrame:
    """Turn one API response per cell (arrays of hours) into one row per cell and hour."""
    hourly = F.col("hourly")
    if not isinstance(df.schema["hourly"].dataType, StringType):
        hourly = F.to_json(hourly)          # Auto Loader may keep it as a struct; normalise to text first
    df = df.withColumn("_h", F.from_json(hourly, HOURLY_SCHEMA))
    zipped = F.arrays_zip(*[F.col("_h")[c].alias(c) for c in ["time"] + WEATHER_VARS])
    rows = df.select(F.col("_cell_id").alias("cell_id"),
                     F.col("latitude").try_cast("double").alias("grid_lat"),
                     F.col("longitude").try_cast("double").alias("grid_lon"),
                     "_ingested_at", F.explode(zipped).alias("r"))
    cols = [F.try_to_timestamp(F.col("r.time"), F.lit("yyyy-MM-dd'T'HH:mm")).alias("time_utc")]
    for v in WEATHER_VARS:
        cols.append(F.col(f"r.{v}").try_cast("int" if v == "weather_code" else "double").alias(v))
    return rows.select("cell_id", "grid_lat", "grid_lon", *cols, "_ingested_at")


def build_silver_weather(spark) -> None:
    """Clean new bronze weather rows and merge them into silver.weather (one row per cell and UTC hour)."""
    utc_session(spark)
    target = f"{CATALOG}.silver.weather"
    df = spark.table(f"{CATALOG}.bronze.weather")
    first_run = not spark.catalog.tableExists(target)
    if not first_run:
        last = spark.table(target).agg(F.max("_ingested_at")).first()[0]
        df = df.filter(F.col("_ingested_at") > last)

    rows = explode_hourly(df)
    # Hours the API has no data for yet come back as nulls: skip them, a later run fills them in.
    has_data = reduce(lambda a, b: a | b, [F.col(v).isNotNull() for v in WEATHER_VARS])
    rows = rows.filter(F.col("time_utc").isNotNull() & has_data)
    # Recent days are downloaded again every day; the newest download wins.
    newest = Window.partitionBy("cell_id", "time_utc").orderBy(F.desc("_ingested_at"))
    rows = rows.withColumn("_rn", F.row_number().over(newest)).filter("_rn = 1").drop("_rn")

    if first_run:
        rows.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    else:
        (DeltaTable.forName(spark, target).alias("s")
            .merge(rows.alias("n"), "s.cell_id = n.cell_id AND s.time_utc = n.time_utc")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    print(f"silver weather: {rows.count():,} cell-hours merged")


# ---------- gold ----------

def weather_features(w: DataFrame) -> DataFrame:
    """Rolling features and a single condition label for every cell and hour.

    Open-Meteo reports precipitation, rain and snowfall as the total of the hour that ENDS at `time_utc`;
    temperature, humidity, wind and cloud cover are values AT `time_utc`."""
    by_cell = Window.partitionBy("cell_id").orderBy(F.col("time_utc").cast("long"))
    hours = lambda a, b: by_cell.rangeBetween(a * 3600, b * 3600)   # noqa: E731
    w = (w.withColumn("precip_3h", F.sum("precipitation").over(hours(-2, 0)))
          .withColumn("precip_24h", F.sum("precipitation").over(hours(-23, 0)))
          .withColumn("snowfall_24h", F.sum("snowfall").over(hours(-23, 0)))
          .withColumn("temp_3h_ago", F.max("temperature_2m").over(hours(-3, -3)))
          .withColumn("temp_change_3h", F.round(F.col("temperature_2m") - F.col("temp_3h_ago"), 1))
          .drop("temp_3h_ago"))
    condition = (F.when(F.col("snowfall") >= SNOW_CM, "snow")
                  .when(F.col("precipitation") >= HEAVY_RAIN_MM, "heavy_rain")
                  .when(F.col("precipitation") >= RAIN_MM, "rain")
                  .when((F.col("relative_humidity_2m") >= FOG_HUMIDITY) | F.col("weather_code").isin(45, 48), "fog")
                  .otherwise("dry"))
    return (w.withColumn("condition", condition)
             .withColumn("is_freezing", F.col("temperature_2m") <= 0)
             .withColumn("is_windy", F.col("wind_gusts_10m") >= WINDY_GUSTS_KMH)
             .withColumn("roads_wet", F.col("precip_3h") >= RAIN_MM)
             .withColumn("time_local", F.from_utc_timestamp("time_utc", NYC_TZ)))


def build_gold_weather_hourly(spark) -> None:
    """gold.weather_hourly: every cell and hour with features. Small (cells x hours), so rebuilt each run.
    It is also the 'exposure' table: how many hours each condition lasted, to turn crash counts into rates."""
    utc_session(spark)
    w = spark.table(f"{CATALOG}.silver.weather").drop("grid_lat", "grid_lon")
    (weather_features(w).write.mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable(f"{CATALOG}.gold.weather_hourly"))
    print("gold weather_hourly rebuilt")
