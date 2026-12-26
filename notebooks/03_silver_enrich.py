
from pyspark.sql import functions as F
from delta.tables import DeltaTable

#cat = "batch_catalog"
#landing = "/Volumes/batch_catalog/bronze/bank/landing"      # your real path
dbutils.widgets.text("catalog", "batch_catalog")
dbutils.widgets.text("landing_path", "/Volumes/batch_catalog/bronze/bank/landing")
cat = dbutils.widgets.get("catalog")
landing = dbutils.widgets.get("landing_path")
if not landing:
    raise ValueError("landing_path parameter is required")

chk_enrich = f"{landing}/_checkpoints/silver_events"

# static side: SCD2 dimensions (renamed to avoid column clashes)
acc = (spark.table(f"{cat}.bank_silver.dim_accounts")
       .select(F.col("account_id").alias("a_account_id"),
               F.col("customer_id").alias("a_customer_id"),
               "branch",
               F.col("effective_from").alias("a_from"),
               F.col("effective_to").alias("a_to")))
cus = (spark.table(f"{cat}.bank_silver.dim_customers")
       .select(F.col("customer_id").alias("c_customer_id"),
               "city", "segment",
               F.col("effective_from").alias("c_from"),
               F.col("effective_to").alias("c_to")))

def upsert(df, table):
    """Insert new rows, update existing ones, matched on event_id."""
    if not spark.catalog.tableExists(table):
        df.limit(0).write.format("delta").saveAsTable(table)     # create empty table with the schema
    (DeltaTable.forName(spark, table).alias("t")
        .merge(df.alias("s"), "t.event_id = s.event_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())

FAIL_AFTER_VALID = False      # flip to True to simulate a crash

def process_batch(batch_df, batch_id):
    batch_df = batch_df.dropDuplicates(["event_id"])
    upsert(batch_df.filter("reject_reason IS NULL"), f"{cat}.bank_silver.silver_events")
    if FAIL_AFTER_VALID:
        raise Exception("simulated failure after valid rows were written")
    upsert(batch_df.filter("reject_reason IS NOT NULL"), f"{cat}.bank_silver.silver_events_rejected")

def run_silver_enrich():
    stream = spark.readStream.table(f"{cat}.bank_silver.silver_events_parsed")
    event_date = F.to_date("event_ts")

    enriched = (stream
        .join(acc, (F.col("account_id") == F.col("a_account_id"))
                   & (event_date >= F.col("a_from")) & (event_date < F.col("a_to")), "left")
        .join(cus, (F.col("a_customer_id") == F.col("c_customer_id"))
                   & (event_date >= F.col("c_from")) & (event_date < F.col("c_to")), "left")
        .withColumn("reject_reason",
                    F.coalesce(F.col("reject_reason"),
                               F.when(F.col("branch").isNull(), F.lit("unknown account"))))
        .select("event_id", "account_id", F.col("a_customer_id").alias("customer_id"),
                "branch", "city", "segment", "txn_type", "amount", "status", "channel",
                "event_ts", "ingest_ts", "reject_reason"))

    q = (enriched.writeStream
            .foreachBatch(process_batch)
            .option("checkpointLocation", chk_enrich)
            .trigger(availableNow=True)
            .start())
    q.awaitTermination()
    print("silver_events:", spark.table(f"{cat}.bank_silver.silver_events").count(),
          "| rejected:", spark.table(f"{cat}.bank_silver.silver_events_rejected").count())

run_silver_enrich()
