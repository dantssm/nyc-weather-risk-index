# Databricks notebook source
# MAGIC %md
# MAGIC # Weather: initial load and the crash-weather join
# MAGIC
# MAGIC Run once, after `03_silver` (it needs `silver.crashes`). Afterwards `04_daily` keeps everything up to date.
# MAGIC
# MAGIC 1. Find the Open-Meteo grid cells that cover NYC -> `silver.weather_cells`
# MAGIC 2. Download the hourly history for those cells (about 80 minutes: it waits between requests to stay under the hourly API limit; if it stops, just run the cell again, finished years are skipped)
# MAGIC 3. Bronze -> silver weather -> gold weather features -> `gold.crashes_weather`
# MAGIC 4. Quality checks and a few sanity checks

# COMMAND ----------

# MAGIC %load_ext autoreload
# MAGIC %autoreload 2

# COMMAND ----------

import sys, os
sys.path.append(os.path.abspath(".."))
from pyspark.sql import functions as F
from src.config import CATALOG
from src.bronze import load_bronze
from src.weather import discover_cells, download_initial, build_silver_weather, build_gold_weather_hourly
from src.gold import build_gold_crashes_weather
from src.weather_checks import run_weather_checks

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Grid cells

# COMMAND ----------

display(discover_cells(spark))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Weather history (resumable)

# COMMAND ----------

download_initial(spark)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Bronze, silver, gold

# COMMAND ----------

load_bronze(spark, "weather")
build_silver_weather(spark)
build_gold_weather_hourly(spark)
build_gold_crashes_weather(spark)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Checks

# COMMAND ----------

run_weather_checks(spark)

# COMMAND ----------

g = spark.table(f"{CATALOG}.gold.crashes_weather")
# Which rule picked the weather cell, and how many crashes got weather
display(g.groupBy("weather_source").agg(F.count("*").alias("crashes"),
                                        F.avg(F.col("temperature_2m").isNotNull().cast("int")).alias("share_with_weather")))

# COMMAND ----------

# Crashes in the two DST hours (ambiguous in November, nonexistent in March)
display(g.groupBy("dst_note").count())

# COMMAND ----------

# Hours and crashes per weather condition: the basis for crash rates per hour of rain, snow, ...
hours = spark.table(f"{CATALOG}.gold.weather_hourly").groupBy("condition").agg(F.count("*").alias("cell_hours"))
crashes = g.groupBy("condition").agg(F.count("*").alias("crashes"), F.avg(F.col("has_injury").cast("int")).alias("injury_share"))
display(hours.join(crashes, "condition", "outer").orderBy("condition"))
