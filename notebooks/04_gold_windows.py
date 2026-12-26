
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

chk_gold = f"{landing}/_checkpoints/gold_account_window"

# fraud rules (change them to tune the demo)
HIGH_VALUE = 80000      # debit total in one window at or above this
VELOCITY = 2            # this many transactions in one window

def upsert_window(batch_df, batch_id):
    target = f"{cat}.bank_gold.gold_account_window"
    if not spark.catalog.tableExists(target):
        batch_df.limit(0).write.format("delta").saveAsTable(target)
    (DeltaTable.forName(spark, target).alias("t")
        .merge(batch_df.alias("s"),
               "t.window_start = s.window_start AND t.account_id = s.account_id AND t.branch = s.branch")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())

def run_gold():
    events = (spark.readStream
                .option("skipChangeCommits", "true")        # silver_events is updated by MERGE
                .table(f"{cat}.bank_silver.silver_events"))

    windows = (events
        .withWatermark("event_ts", "10 minutes")
        .groupBy(F.window("event_ts", "5 minutes"), "account_id", "branch")
        .agg(F.count("*").alias("txn_count"),
             F.sum(F.when(F.col("txn_type") == "DEBIT", F.col("amount")).otherwise(0)).alias("debit_total"),
             F.sum(F.when(F.col("txn_type") == "CREDIT", F.col("amount")).otherwise(0)).alias("credit_total"),
             F.max("amount").alias("max_amount"),
             F.sum(F.when(F.col("status") == "FAILED", 1).otherwise(0)).alias("failed_count"))
        .select(F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "account_id", "branch", "txn_count", "debit_total", "credit_total",
                "max_amount", "failed_count")
        .withColumn("fraud_reason",
            F.when(F.col("debit_total") >= HIGH_VALUE, F.lit("high value"))
             .when(F.col("txn_count") >= VELOCITY, F.lit("high velocity"))))

    q = (windows.writeStream
            .outputMode("update")
            .foreachBatch(upsert_window)
            .option("checkpointLocation", chk_gold)
            .trigger(availableNow=True)
            .start())
    q.awaitTermination()

    # derived tables, rebuilt from the account-level windows (small, so a full rebuild is fine)
    spark.sql(f"""
        CREATE OR REPLACE TABLE {cat}.bank_gold.gold_fraud_flags AS
        SELECT * FROM {cat}.bank_gold.gold_account_window WHERE fraud_reason IS NOT NULL""")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {cat}.bank_gold.gold_branch_window AS
        SELECT branch, window_start, window_end,
               SUM(txn_count) AS txn_count, SUM(debit_total) AS debit_total,
               SUM(credit_total) AS credit_total, SUM(failed_count) AS failed_count,
               COUNT(DISTINCT account_id) AS active_accounts
        FROM {cat}.bank_gold.gold_account_window
        GROUP BY branch, window_start, window_end""")
    print("windows:", spark.table(f"{cat}.bank_gold.gold_account_window").count(),
          "| flags:", spark.table(f"{cat}.bank_gold.gold_fraud_flags").count())

run_gold()
