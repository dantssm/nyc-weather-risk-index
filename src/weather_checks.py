"""Data quality checks on silver weather and the crash-weather join. Raises if any check fails."""

import datetime as dt
from pyspark.sql import functions as F
from src.config import CATALOG

MIN_JOIN_COVERAGE = 0.99   # share of crashes (older than a week) that must have weather


def run_weather_checks(spark) -> list:
    w = spark.table(f"{CATALOG}.silver.weather")
    cells = spark.table(f"{CATALOG}.silver.weather_cells")
    g = spark.table(f"{CATALOG}.gold.crashes_weather")
    total_w, total_g = w.count(), g.count()

    per_cell = w.groupBy("cell_id").agg(F.count("*").alias("n"), F.min("time_utc").alias("lo"), F.max("time_utc").alias("hi"))
    expected_hours = (F.col("hi").cast("long") - F.col("lo").cast("long")) / 3600 + 1
    old = g.filter(F.col("crash_date") < F.date_sub(F.current_date(), 7))
    old_total = old.count()

    checks = {
        "weather_not_empty": total_w > 0,
        "weather_all_cells": per_cell.count() == cells.count(),
        "weather_no_duplicates": w.select("cell_id", "time_utc").distinct().count() == total_w,
        "weather_no_gaps": per_cell.filter(F.col("n") != expected_hours).count() == 0,
        "weather_values_in_range": w.filter(~F.col("temperature_2m").between(-40, 50)
                                            | ~F.col("relative_humidity_2m").between(0, 100)
                                            | ~F.col("precipitation").between(0, 200)
                                            | ~F.col("wind_gusts_10m").between(0, 250)).count() == 0,
        "join_keeps_all_crashes": total_g == spark.table(f"{CATALOG}.silver.crashes").count(),
        "join_no_duplicate_ids": g.select("collision_id").distinct().count() == total_g,
        "join_coverage": old_total > 0 and old.filter(F.col("temperature_2m").isNotNull()).count() / old_total >= MIN_JOIN_COVERAGE,
    }
    rows = [(dt.datetime.now(), name, bool(ok)) for name, ok in checks.items()]
    spark.createDataFrame(rows, "run_at timestamp, check string, passed boolean") \
         .write.mode("append").saveAsTable(f"{CATALOG}.logs.quality_checks")
    failed = [n for n, ok in checks.items() if not ok]
    if failed:
        raise ValueError(f"Weather quality checks failed: {failed}")
    return rows
