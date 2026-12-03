"""Clean bronze crashes into a typed, deduplicated silver table."""

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window, functions as F
from src.config import CATALOG

COUNT_COLS = ["number_of_persons_injured", "number_of_persons_killed",
              "number_of_pedestrians_injured", "number_of_pedestrians_killed",
              "number_of_cyclist_injured", "number_of_cyclist_killed",
              "number_of_motorist_injured", "number_of_motorist_killed"]
DROP_COLS = ["location", "_rescued_data", ":created_at", ":id", ":version",
             "_source_file"]

def add_timestamp(df: DataFrame) -> DataFrame:
    """Combine crash_date ('2021-09-11T00:00:00.000') and crash_time ('13:30') into crash_ts."""
    day = F.substring("crash_date", 1, 10)
    ts = F.try_to_timestamp(F.concat_ws(" ", day, "crash_time"), F.lit("yyyy-MM-dd H:mm"))
    return (df.withColumn("crash_ts", ts)
              .withColumn("crash_date", F.to_date("crash_ts"))
              .withColumn("crash_hour", F.date_trunc("hour", "crash_ts")))

def fix_types(df: DataFrame) -> DataFrame:
    """Turn text into numbers and tidy the borough name. collision_id stays text."""
    df = df.withColumn("latitude", F.col("latitude").try_cast("double"))
    df = df.withColumn("longitude", F.col("longitude").try_cast("double"))
    df = df.withColumn("borough", F.upper(F.trim("borough")))
    df = df.withColumn("updated_at", F.try_to_timestamp(F.col("`:updated_at`")))
    for c in COUNT_COLS:
        df = df.withColumn(c, F.col(c).try_cast("int"))
    return df

def fix_coordinates(df: DataFrame) -> DataFrame:
    """Blank out coordinates outside NYC (e.g. 0, 0)."""
    in_nyc = F.col("latitude").between(40.4, 41.0) & F.col("longitude").between(-74.3, -73.6)
    return (df.withColumn("latitude", F.when(in_nyc, F.col("latitude")))
              .withColumn("longitude", F.when(in_nyc, F.col("longitude"))))

def build_silver_crashes(spark) -> None:
    """Clean new bronze rows and merge them into silver. Builds silver from scratch the first time."""
    target, quarantine = f"{CATALOG}.silver.crashes", f"{CATALOG}.silver.crashes_quarantine"
    df = spark.table(f"{CATALOG}.bronze.crashes")
    first_run = not spark.catalog.tableExists(target)
    if not first_run:
        seen = spark.table(target).select("_ingested_at").union(spark.table(quarantine).select("_ingested_at"))
        last = seen.agg(F.max("_ingested_at")).first()[0]
        df = df.filter(F.col("_ingested_at") > last)

    df = fix_coordinates(fix_types(add_timestamp(df))).drop(":updated_at", *DROP_COLS)
    reason = F.when(F.col("collision_id").isNull(), "missing collision_id").when(F.col("crash_ts").isNull(), "bad crash_ts")
    df = df.withColumn("reason", reason)
    newest = Window.partitionBy("collision_id").orderBy(F.desc("updated_at"), F.desc("_ingested_at"))
    good = (df.filter(F.col("reason").isNull())
              .withColumn("_rn", F.row_number().over(newest))
              .filter("_rn = 1").drop("_rn", "reason"))
    bad = df.filter(F.col("reason").isNotNull())

    if first_run:
        good.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
        bad.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(quarantine)
    else:
        (DeltaTable.forName(spark, target).alias("s")
            .merge(good.alias("n"), "s.collision_id = n.collision_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
        bad.write.mode("append").saveAsTable(quarantine)
    print(f"silver: {good.count():,} rows merged, {bad.count():,} quarantined")
