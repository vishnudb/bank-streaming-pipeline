
dbutils.widgets.text("catalog", "batch_catalog")
cat = dbutils.widgets.get("catalog")

r = spark.sql(f"""
SELECT
 (SELECT COUNT(DISTINCT get_json_object(value, '$.event_id')) FROM {cat}.bank_bronze.bronze_events) AS bronze_distinct,
 (SELECT COUNT(*) FROM {cat}.bank_silver.silver_events_parsed) AS parsed,
 (SELECT COUNT(*) FROM {cat}.bank_silver.silver_events) AS valid,
 (SELECT COUNT(*) FROM {cat}.bank_silver.silver_events_rejected) AS rejected,
 (SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM {cat}.bank_silver.silver_events) AS dupes,
 (SELECT COALESCE(SUM(txn_count), 0) FROM {cat}.bank_gold.gold_account_window) AS gold_txn
""").first()
print(r)

assert r.bronze_distinct == r.parsed, f"bronze distinct {r.bronze_distinct} != parsed {r.parsed}"
assert r.valid + r.rejected == r.parsed, f"valid+rejected {r.valid + r.rejected} != parsed {r.parsed}"
assert r.dupes == 0, f"{r.dupes} duplicate event_ids in silver"
assert r.gold_txn == r.valid, f"gold {r.gold_txn} != valid {r.valid} (late events beyond the watermark?)"
print("All checks passed")
