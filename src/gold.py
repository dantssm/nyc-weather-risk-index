"""Join every silver crash with the weather of its grid cell and hour: gold.crashes_weather."""

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, functions as F
from src.config import CATALOG, NYC_TZ
from src.weather import nearest_cell, utc_session

ONE_HOUR = F.expr("INTERVAL 1 HOUR")
PREV_HOUR_COLS = ["condition", "precipitation", "snowfall", "precip_3h", "roads_wet", "temperature_2m"]


def align_times(df: DataFrame) -> DataFrame:
    """Crash times are NYC wall-clock time with no timezone. Convert them to UTC, the timezone of the weather data.

    - crash_ts_utc: the crash time in UTC (EST = UTC-5 in winter, EDT = UTC-4 in summer).
    - weather_hour_utc: the weather row of the hour the crash happened in. Open-Meteo stamps precipitation
      at the END of the hour, so a crash at 17:30 UTC takes the row stamped 18:00 (rain of 17:00-18:00).
      The previous hour (row 17:00, all before the crash) is joined too, as the *_prev_hour columns.
    - dst_note: two hours a year cannot be converted exactly.
      'ambiguous'   - in November, 01:00-01:59 happens twice; Spark takes the first (EDT) one.
      'nonexistent' - in March, 02:00-02:59 is skipped; Spark moves the time one hour forward.
    """
    # The wall-clock time is rebuilt from the source text (crash_date + crash_time), so the result does not
    # depend on the Spark session timezone that was active when silver parsed crash_ts.
    wall = F.try_to_timestamp(F.concat_ws(" ", F.date_format("crash_date", "yyyy-MM-dd"), "crash_time"),
                              F.lit("yyyy-MM-dd H:mm"))          # read in a UTC session = wall clock as is
    utc = F.to_utc_timestamp(wall, NYC_TZ)
    note = (F.when(F.from_utc_timestamp(utc, NYC_TZ) != wall, "nonexistent")
             .when(F.from_utc_timestamp(utc + ONE_HOUR, NYC_TZ) == wall, "ambiguous"))
    return (df.withColumn("crash_ts_utc", utc)
              .withColumn("weather_hour_utc", F.date_trunc("hour", utc) + ONE_HOUR)
              .withColumn("dst_note", note))


def assign_cells(spark, crashes: DataFrame) -> DataFrame:
    """Pick each crash's weather cell. By coordinates when they exist, else by borough, else the
    Manhattan cell for the whole city. `weather_source` says which rule was used."""
    cells = spark.table(f"{CATALOG}.silver.weather_cells")
    home = (cells.select(F.col("cell_id").alias("_home_cell"), F.explode("home_of_boroughs").alias("borough")))
    city_row = home.filter(F.col("borough") == "MANHATTAN").first()
    if city_row is None:   # should not happen with real data; fall back to the cell with most crashes
        city_row = cells.orderBy(F.desc("crashes")).select(F.col("cell_id").alias("_home_cell")).first()
    city = city_row["_home_cell"]
    df = nearest_cell(crashes, cells, "collision_id").join(F.broadcast(home), "borough", "left")
    source = (F.when(F.col("cell_id").isNotNull(), "coordinates")
               .when(F.col("_home_cell").isNotNull(), "borough")
               .otherwise("citywide"))
    return (df.withColumn("weather_source", source)
              .withColumn("cell_id", F.coalesce("cell_id", "_home_cell", F.lit(city)))
              .drop("_home_cell"))


def join_weather(spark, crashes: DataFrame) -> DataFrame:
    """Crashes + time alignment + cell + the weather of that cell and hour (left join: no crash is lost)."""
    weather = (spark.table(f"{CATALOG}.gold.weather_hourly")
                    .withColumnRenamed("time_utc", "weather_hour_utc")
                    .withColumnRenamed("_ingested_at", "_weather_ingested_at")
                    .drop("time_local"))
    # The hour before the crash's hour: weather that is entirely before the crash.
    prev = weather.select("cell_id", (F.col("weather_hour_utc") + ONE_HOUR).alias("weather_hour_utc"),
                          *[F.col(c).alias(f"{c}_prev_hour") for c in PREV_HOUR_COLS])
    df = assign_cells(spark, align_times(crashes))
    df = (df.join(weather, ["cell_id", "weather_hour_utc"], "left")
            .join(prev, ["cell_id", "weather_hour_utc"], "left"))
    # A missing count means 0; otherwise one null count would make the sum null and hide the other.
    injured = F.coalesce("number_of_persons_injured", F.lit(0)) + F.coalesce("number_of_persons_killed", F.lit(0))
    return (df.withColumnRenamed("_ingested_at", "_crash_ingested_at")
              .withColumn("hour_of_day", F.split("crash_time", ":")[0].try_cast("int"))
              .withColumn("day_of_week", F.date_format("crash_date", "E"))
              .withColumn("has_injury", injured > 0))


def build_gold_crashes_weather(spark) -> None:
    """Build gold.crashes_weather the first time, then update only what changed:
    - crashes that are new or corrected in silver since the last build, and
    - crashes at or after the earliest weather hour that changed (recent weather is revised for a few days,
      and the newest crashes get their weather only once it exists)."""
    utc_session(spark)
    target = f"{CATALOG}.gold.crashes_weather"
    silver = spark.table(f"{CATALOG}.silver.crashes")

    if not spark.catalog.tableExists(target):
        df = join_weather(spark, silver)
        df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
        print(f"gold crashes_weather built: {spark.table(target).count():,} rows")
        return

    last_crash, last_weather = spark.table(target).agg(F.max("_crash_ingested_at"), F.max("_weather_ingested_at")).first()
    changed_from = (spark.table(f"{CATALOG}.gold.weather_hourly")
                         .filter(F.col("_ingested_at") > last_weather if last_weather else F.lit(True))
                         .agg(F.min("time_utc")).first()[0])
    redo = F.col("_ingested_at") > F.lit(last_crash)
    if changed_from is not None:
        redo = redo | (F.col("weather_hour_utc") >= F.lit(changed_from))
    todo = align_times(silver).filter(redo).drop("crash_ts_utc", "weather_hour_utc", "dst_note")
    df = join_weather(spark, todo)

    (DeltaTable.forName(spark, target).alias("g")
        .merge(df.alias("n"), "g.collision_id = n.collision_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())
    print(f"gold crashes_weather: {df.count():,} rows merged (weather changed from {changed_from})")
