# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import sys, os, datetime as dt
sys.path.append(os.path.abspath(".."))
from pyspark.sql import functions as F
from src.config import CATALOG, DATASETS
from src.ingest.socrata import download
from src.bronze import load_bronze
from src.silver import build_silver_crashes
from src.checks import run_checks
from src.weather import download_daily, build_silver_weather, build_gold_weather_hourly
from src.gold import build_gold_crashes_weather
from src.weather_checks import run_weather_checks

# COMMAND ----------

last = spark.table(f"{CATALOG}.bronze.crashes").agg(F.max(":updated_at")).first()[0]
new_rows = download(DATASETS["crashes"], "crashes", where=f":updated_at > '{last}'")
load_bronze(spark, "crashes")
build_silver_crashes(spark)
run_checks(spark)


# COMMAND ----------

# Weather and the crash-weather join
download_daily(spark)
load_bronze(spark, "weather")
build_silver_weather(spark)
build_gold_weather_hourly(spark)
build_gold_crashes_weather(spark)
run_weather_checks(spark)

# COMMAND ----------

# Run log last, so it is written only when every step above succeeded
silver = spark.table(f"{CATALOG}.silver.crashes").count()
spark.createDataFrame([(dt.datetime.now(), new_rows, silver, "ok")],
                      "run_at timestamp, downloaded int, silver_rows long, status string") \
     .write.mode("append").saveAsTable(f"{CATALOG}.logs.pipeline_runs")
