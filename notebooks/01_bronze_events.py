
from pyspark.sql import functions as F

#cat = "batch_catalog"
#landing = "/Volumes/batch_catalog/bronze/bank/landing"     # your real path
dbutils.widgets.text("catalog", "batch_catalog")
dbutils.widgets.text("landing_path", "/Volumes/batch_catalog/bronze/bank/landing")
cat = dbutils.widgets.get("catalog")
landing = dbutils.widgets.get("landing_path")
if not landing:
    raise ValueError("landing_path parameter is required")

events_dir = f"{landing}/events"
chk_bronze = f"{landing}/_checkpoints/bronze_events"

def run_bronze():
    q = (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "text")                  # one row per line, column: value
            .load(events_dir)
            .select(F.col("value"),
                    F.col("_metadata.file_path").alias("source_file"),
                    F.current_timestamp().alias("ingest_ts"))
         .writeStream
            .option("checkpointLocation", chk_bronze)
            .trigger(availableNow=True)
            .toTable(f"{cat}.bank_bronze.bronze_events"))
    q.awaitTermination()
    print("bronze_events rows:", spark.table(f"{cat}.bank_bronze.bronze_events").count())

run_bronze()
