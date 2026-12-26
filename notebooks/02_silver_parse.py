
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

#cat = "batch_catalog"
#landing = "/Volumes/batch_catalog/bronze/bank/landing"      # your real path
dbutils.widgets.text("catalog", "batch_catalog")
dbutils.widgets.text("landing_path", "/Volumes/batch_catalog/bronze/bank/landing")

cat = dbutils.widgets.get("catalog")
landing = dbutils.widgets.get("landing_path")
if not landing:
    raise ValueError("landing_path parameter is required")

chk_silver = f"{landing}/_checkpoints/silver_events_parsed"

event_schema = StructType([
    StructField("event_id", StringType()),
    StructField("account_id", IntegerType()),
    StructField("txn_type", StringType()),
    StructField("amount", DoubleType()),
    StructField("status", StringType()),
    StructField("channel", StringType()),
    StructField("event_time", StringType()),
])

def run_silver_parse():
    parsed = (spark.readStream.table(f"{cat}.bank_bronze.bronze_events")
        .select(F.from_json("value", event_schema).alias("e"), "source_file", "ingest_ts")
        .select("e.*", "source_file", "ingest_ts")
        .withColumn("event_ts", F.to_timestamp("event_time"))
        .withColumn("amount", F.col("amount").cast("decimal(12,2)"))
        .withColumn("txn_type", F.upper(F.trim("txn_type")))
        .withColumn("status", F.upper(F.trim("status")))
        .withColumn("reject_reason",
            F.when(F.col("event_id").isNull() | F.col("event_ts").isNull(), "malformed event")
             .when(F.col("amount").isNull(), "amount missing")
             .when(F.col("amount") <= 0, "amount not positive")))

    deduped = (parsed
        .withWatermark("event_ts", "10 minutes")
        .dropDuplicates(["event_id", "event_ts"]))

    q = (deduped.writeStream
            .option("checkpointLocation", chk_silver)
            .trigger(availableNow=True)
            .toTable(f"{cat}.bank_silver.silver_events_parsed"))
    q.awaitTermination()
    print("silver_events_parsed rows:", spark.table(f"{cat}.bank_silver.silver_events_parsed").count())

run_silver_parse()
