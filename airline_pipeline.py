# Airline Flight Delay and Revenue Pipeline (Databricks notebook source)
from pyspark.sql.functions import current_timestamp, col, to_timestamp, when, lit

# ---- Bronze: Auto Loader ----
src = "/Volumes/workspace/default/airline_landing/flights"
chk = "/Volumes/workspace/default/airline_landing/_checkpoints/bronze"

df = (spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "csv")
      .option("header", "true")
      .option("cloudFiles.schemaLocation", chk + "/schema")
      .load(src)
      .withColumn("_ingest_time", current_timestamp())
      .withColumn("_source_file", col("_metadata.file_path")))

(df.writeStream
   .option("checkpointLocation", chk)
   .trigger(availableNow=True)
   .toTable("workspace.default.bronze_flights")
   .awaitTermination())

# ---- Silver + Quarantine ----
bronze = spark.table("workspace.default.bronze_flights")
typed = (bronze
    .withColumn("dep_time", to_timestamp("dep_time"))
    .withColumn("scheduled_min", col("scheduled_min").cast("int"))
    .withColumn("actual_min", col("actual_min").cast("int"))
    .withColumn("passengers", col("passengers").cast("int"))
    .withColumn("fare", col("fare").cast("double")))

bad_cond = (col("flight_no").isNull() | (col("flight_no") == "") | (col("passengers") < 0))

quarantine = (typed.filter(bad_cond)
    .withColumn("reason",
        when(col("flight_no").isNull() | (col("flight_no") == ""), lit("missing flight_no"))
        .otherwise(lit("negative passengers")))
    .select("flight_id", "flight_no", "route", "passengers", "reason"))

silver = (typed.filter(~bad_cond)
    .dropDuplicates(["flight_id"])
    .select("flight_id", "flight_no", "route", "dep_time",
            "scheduled_min", "actual_min", "passengers", "fare"))

quarantine.write.mode("overwrite").saveAsTable("workspace.default.quarantine_flights")
silver.write.mode("overwrite").saveAsTable("workspace.default.silver_flights")

# ---- Gold ----
spark.sql("""
CREATE OR REPLACE TABLE workspace.default.gold_flight_status AS
SELECT flight_id, flight_no, route, dep_time, scheduled_min, actual_min,
       (actual_min - scheduled_min) AS delay_min,
       CASE WHEN (actual_min - scheduled_min) > 45 THEN 'DELAYED' ELSE 'ON_TIME' END AS status
FROM workspace.default.silver_flights
""")

spark.sql("""
CREATE OR REPLACE TABLE workspace.default.gold_route_summary AS
SELECT route, COUNT(*) AS flights, SUM(passengers) AS total_passengers,
       ROUND(SUM(passengers * fare), 2) AS revenue,
       ROUND(100.0 * SUM(CASE WHEN (actual_min - scheduled_min) <= 45 THEN 1 ELSE 0 END) / COUNT(*), 1) AS on_time_pct
FROM workspace.default.silver_flights
GROUP BY route
ORDER BY revenue DESC
""")
