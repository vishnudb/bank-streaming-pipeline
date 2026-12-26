# Bank Transaction Events Streaming Pipeline (Databricks, Structured Streaming, Delta Lake)

A near-real-time pipeline that ingests bank transaction events, cleans and deduplicates them with watermarks, enriches them with SCD Type 2 account and customer dimensions, and produces 5-minute window aggregations and fraud flags. Built on Databricks with the medallion architecture and Structured Streaming. Companion to [bank-batch-lakehouse](https://github.com/vishnudb/bank-batch-lakehouse), whose SCD2 dimensions it reuses.

## Architecture

![Architecture](docs/architecture.png)

```
Event generator (JSON lines files, every few seconds)
   - duplicates, late events and bad events on purpose
        |
        v
BRONZE   bronze_events          raw JSON string + source_file, ingest_ts   (Auto Loader, text)
        |
        v
SILVER   silver_events_parsed   typed columns, reject_reason, watermark deduplication
        |
        v
SILVER   silver_events          valid events enriched via stream-static join to dim_accounts / dim_customers (as-of event date)
         silver_events_rejected invalid events with reason
        |
        v
GOLD     gold_account_window    per account, 5-minute window
         gold_fraud_flags       windows that triggered a rule
         gold_branch_window     per branch, 5-minute window
        |
        v
VALIDATE reconciliation checks (job fails if counts do not match)
```

## Design decisions

- **Micro-batch streaming with `availableNow`.** The workspace uses serverless compute, which does not allow continuous (`processingTime`) triggers. Each run processes all new data since the last checkpoint and then stops. Scheduled every few minutes, it behaves as near-real-time. The same code would run continuously on a cluster with a time-based trigger.
- **Kafka-ready bronze.** Bronze stores each event as a raw JSON string (`value`), the way Kafka delivers it. Replacing the file source with `spark.readStream.format("kafka")` would only change the read in bronze. Kafka was not used in this project, because no broker was available to the workspace.
- **Watermark deduplication.** `withWatermark("event_ts", "10 minutes")` with `dropDuplicates(["event_id", "event_ts"])` removes repeated events and bounds the state kept in memory.
- **As-of join to SCD2 dimensions.** Events are joined to `dim_accounts` and `dim_customers` on the event date, so each event carries the branch and segment that were valid when it happened.
- **At-least-once stream, idempotent sink.** Silver and gold write with `foreachBatch` and `MERGE`, so a retried batch never creates duplicates.
- **Windowed aggregation in update mode.** Changed windows are emitted with their running totals and merged by window key.
- **`skipChangeCommits`.** `silver_events` is written by `MERGE`, so downstream streams ignore the update commits instead of failing.

## Tables

| Layer | Table | Description |
| --- | --- | --- |
| Bronze | `bronze_events` | Raw event JSON with `source_file` and `ingest_ts` |
| Silver | `silver_events_parsed` | Typed, deduplicated events with an optional `reject_reason` |
| Silver | `silver_events` | Valid events enriched with branch, city, segment |
| Silver | `silver_events_rejected` | Invalid events with the reason |
| Gold | `gold_account_window` | Count, debit and credit totals, max amount, failed count per account and 5-minute window |
| Gold | `gold_fraud_flags` | Windows with a fraud reason (`high value` or `high velocity`) |
| Gold | `gold_branch_window` | Totals per branch and 5-minute window |

## Fraud rules (configurable)

| Rule | Condition in one 5-minute window |
| --- | --- |
| High value | Debit total at or above 80,000 |
| High velocity | 2 or more transactions on one account |

## Workflow job

![Job run graph](docs/jobs_run_graph.png)

`bank_events_stream` runs five tasks in order: `01_bronze_events`, `02_silver_parse`, `03_silver_enrich`, `04_gold_windows`, `05_validate`. Job parameters: `catalog` and `landing_path`.

## Validation

`05_validate` fails the job if any of these is false:
- distinct events in bronze = rows in `silver_events_parsed`
- valid + rejected = rows in `silver_events_parsed`
- no duplicate `event_id` in `silver_events`
- transactions counted in the gold windows = valid events (a difference means events arrived later than the watermark)

## Reliability tests

| Test | Result |
| --- | --- |
| Rerun a stage with no new data | Counts unchanged |
| New events through all stages | Counts grow by the new distinct events only |
| Simulated crash after the valid rows were written | Batch was reprocessed on the next run; counts reconciled and no duplicates |
| Checkpoint reset and reprocess | Same counts, because the `MERGE` is idempotent |

## Results (sample data)

The data is synthetic and small (a few hundred events). It is built to test pipeline logic, not performance.

| Check | Result |
| --- | --- |
| Distinct events in bronze | 184 |
| Parsed events in silver | 184 |
| Valid / rejected | 176 / 8 |
| Events counted in gold windows | 176 |
| Duplicate `event_id` in silver | 0 |

## Repository layout

```
bank-streaming-pipeline/
  README.md
  data_generator/
    event_generator.py
  notebooks/
    01_bronze_events.py
    02_silver_parse.py
    03_silver_enrich.py
    04_gold_windows.py
    05_validate.py
  docs/
    architecture.png
    jobs_run_graph.png
```

## How to run

1. Run the SCD2 load from `bank-batch-lakehouse` first, so `dim_accounts` and `dim_customers` exist in `<your_catalog>.bank_silver`.
2. Import the notebooks and create the schemas `bank_bronze`, `bank_silver` and `bank_gold` if they do not exist.
3. Set the parameters `catalog` and `landing_path` (for example `/Volumes/<catalog>/<schema>/bank/landing`).
4. Run `data_generator/event_generator.py` to write event files into `landing/events/`.
5. Run the notebooks in order, or create the job `bank_events_stream` with the five tasks.
6. Generate more events and run the job again to see new data flow through.

## Skills demonstrated

- **Streaming:** Structured Streaming, Auto Loader, checkpoints, `availableNow` micro-batches, watermarks, windowed aggregations, stream-static joins, `foreachBatch`
- **Data modeling:** medallion architecture, as-of joins to SCD Type 2 dimensions
- **Reliability:** idempotent `MERGE` sinks, failure and recovery testing, reconciliation checks
- **Orchestration:** Databricks Workflows with parameters

## Limitations and next steps

- Runs as micro-batches on serverless compute; a continuous trigger needs a classic cluster.
- The source is files, not Kafka. A Kafka source is a one-cell change in bronze.
- Possible extensions: a declarative pipeline version with expectations, Unity Catalog column masking, alerts on fraud flags.
