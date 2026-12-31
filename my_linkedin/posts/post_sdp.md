Written for: data engineers and Databricks practitioners reading a LinkedIn long-form article.

---

# From Batch to Streaming: What Nobody Tells You About Data Recovery in a Medallion Lakehouse

*A practical guide to the five failure scenarios every data engineer will face — and exactly how to fix each one*

---

## The Monday Morning Call

It's 9AM. Finance is on the phone. Orders are missing from the revenue report.

You check the pipeline. Green. No failures. The dashboard shows the pipeline ran successfully every hour since Friday. But the numbers are wrong, and they've been wrong since Monday morning.

You have two questions: *what broke*, and *how do I fix it without making it worse?*

If you've spent your career in batch pipelines — scheduled MERGE statements, stored procedures, nightly loads — your first instinct is to find the bad run and re-execute it. But in a streaming Medallion architecture, that instinct will sometimes lead you to the right answer, and sometimes make things significantly worse.

This article is about understanding *why*, and building a decision framework you can use the next time it happens.

---

## First, the Foundation: What Medallion Architecture Actually Means

Before we talk about recovery, we need to agree on what the layers are for — because the purpose of each layer determines the right recovery strategy for each failure type.

The Medallion pattern organises data into three layers:

**Bronze — The Shoebox**

Bronze is raw storage. Everything that arrives from the source lands here, exactly as it arrived. Duplicates, nulls, malformed records, schema drift — all of it goes in. Bronze never gets cleaned. Bronze never gets modified. Bronze is the permanent record of what your systems received and when.

If your business were a shop, bronze is the box of paper receipts you keep in a drawer. You don't edit receipts. You don't throw them away. If the accountant makes a mistake in the ledger, you go back to the receipts to fix it.

Bronze answers one question: *What arrived?*

**Silver — The Ledger**

Silver takes the raw bronze data and applies quality rules: drop duplicates, validate required fields, enforce data types, quarantine rows that don't meet expectations. The result is a clean, trusted dataset that the business can rely on.

Silver is where your domain logic lives. It's also where most recovery work happens, because it's where human decisions get encoded — and human decisions sometimes get encoded incorrectly.

Silver answers one question: *Is it right?*

**Gold — The Report**

Gold is built from silver. It aggregates, joins, and summarises data to serve specific business questions: revenue by region per day, fraud alerts in real time, customer lifetime value. You can have multiple gold tables from a single silver layer, each serving a different team or use case.

Gold answers one question: *Useful for what?*

The dependency chain is strictly one-directional: Bronze → Silver → Gold. This matters for recovery, as we'll see.

---

## The Mental Model Shift: From Batch to Streaming

In a traditional batch architecture, a run is a unit of work. If the 6AM run fails, you re-run it. If the data is wrong, you truncate the table and reload. The pipeline is stateless — each run starts fresh from the source.

Spark Declarative Pipelines (DLT) work differently. Each streaming table maintains a **checkpoint** — a record of exactly how far through the source data the pipeline has processed. When a run completes, the checkpoint advances. When the next run starts, it picks up exactly where the previous run left off.

This changes the nature of failure. In batch, failure means *nothing happened* — you re-run. In streaming, failure can mean one of three very different things:

1. The pipeline stopped before finishing — checkpoint preserved, easy recovery
2. The pipeline finished but applied wrong logic — checkpoint advanced, manual recovery needed
3. The source data itself was wrong — recovery depends on what the source does next

Each of these requires a completely different response. Applying the wrong response makes things worse.

---

## Scenario One: The Pipeline Crashed

**What happened:** Infrastructure failure — out-of-memory error, spot instance preempted, network timeout. The pipeline stopped mid-run at 6AM. The 7AM run hasn't started yet.

**What most batch engineers do:** Manually trigger a re-run for the 6AM window, worried that data was lost.

**What actually needs to happen:** Nothing.

The DLT checkpoint recorded the last successfully committed offset before the crash. When the 7AM run starts, it reads from that offset forward — processing everything the 6AM run missed, plus the new 7AM data, in the same run.

No data is lost. No duplicates are created. No manual intervention needed.

This is one of the most underappreciated benefits of streaming over batch. The checkpoint is an automatic, precise recovery mechanism. In batch, a failed run leaves you calculating which records to reload and which to skip. In streaming, the checkpoint handles all of that for you.

**Rule:** If the pipeline crashed and produced no output, do nothing. The next scheduled run will catch up automatically.

---

## Scenario Two: The Pipeline Ran — But the Rule Was Wrong

**What happened:** A developer deployed a new deduplication rule on Monday. The rule was too strict — it was dropping valid orders that happened to share a customer ID and order date, treating them as duplicates when they weren't. The pipeline ran successfully every hour since Monday. Silver has been missing valid orders for four days.

This is the scenario that catches people out. The pipeline is green. No alerts fired. The checkpoint advanced correctly. But silver has been silently wrong since Monday morning.

**What most batch engineers do:** Look for the failed run. Find none. Get confused.

**What actually needs to happen:**

Step one: Fix the rule in the pipeline code.

Step two: Identify the affected time window — Monday to today.

Step three: Write a batch notebook that reads that window from bronze, re-applies the *corrected* logic, and MERGE-upserts the corrected rows back into silver.

```python
from delta.tables import DeltaTable
from pyspark.sql import functions as F

BACKFILL_FROM = "2024-06-10"  # Monday
BACKFILL_TO   = "2024-06-14"  # Today

# Read the affected window from bronze
bronze_window = (
    spark.read.table("catalog.schema.orders_bronze")
        .filter(F.col("_ingested_at").between(BACKFILL_FROM, BACKFILL_TO))
        .filter(F.col("customer_id").isNotNull())
        .filter(F.col("amount") > 0)
        # Apply the FIXED dedup logic — not the old broken one
        .dropDuplicates(["order_id", "updated_at"])
)

# Merge corrected rows into silver
silver = DeltaTable.forName(spark, "catalog.schema.orders_silver")

silver.alias("t").merge(
    bronze_window.alias("s"),
    "t.order_id = s.order_id"
).whenMatchedUpdateAll(
).whenNotMatchedInsertAll(
).execute()
```

The key insight here: bronze is clean. Bronze has the right raw data. The problem was in silver's transformation logic, not in what arrived. So you replay from bronze with the corrected logic, and silver becomes correct.

**Rule:** If your pipeline ran but applied wrong logic, fix the rule and batch MERGE the affected window from bronze back into silver. Bronze is your source of truth for replaying.

---

## Scenario Three: The Source Sent Bad Data

This is the scenario that most confuses engineers coming from batch, because it has two completely different answers depending on a single question: *did the source resend the corrected data, or did they just fix it in place?*

### Case A: The Source Resends Corrected Records

**What happened:** The source system had a bug Monday and Tuesday that was writing incorrect `amount` values on some orders. Wednesday morning they fixed the bug and their system resent the corrected events. These corrected events have landed in your cloud storage and been ingested into bronze.

**What needs to happen:** Nothing.

This is CDC working as designed. DLT's `apply_changes()` function uses a `sequence_by` column — typically `updated_at` or an event timestamp — to determine which version of a record is the most recent. The corrected events have a later timestamp than the bad ones. On the next pipeline run, `apply_changes()` processes the corrected events, they win on sequence, and silver updates to the correct values.

```python
dlt.apply_changes(
    target      = "orders_silver",
    source      = "orders_bronze",
    keys        = ["order_id"],
    sequence_by = "updated_at",   # corrected record (Wed) beats bad record (Mon-Tue)
    apply_as_deletes = F.expr("op = 'D'"),
    except_column_list = ["op", "_ingested_at"]
)
```

The pipeline is idempotent. The source resent the data. Silver self-heals. No manual work required.

**Rule:** If the source resends corrected records via CDC, do nothing. `apply_changes()` picks the latest event as the winner. Silver corrects itself on the next run.

---

### Case B: The Source Fixed in Place — No Resend

**What happened:** Same data quality issue. But this source system is an older batch system without CDC capability. The team went into their database on Wednesday morning and ran `UPDATE orders SET amount = correct_value WHERE ...`. No new events were emitted. No new files landed in your cloud storage.

Bronze still has the original bad rows from Monday and Tuesday. The pipeline has nothing new to process. Silver will never self-correct — it has no idea anything changed.

This is the scenario where many engineers reach for the wrong tool. The instinct is "go back 2 days in bronze" — but bronze has the bad data. Replaying from bronze gives you the bad data again.

The correct fix:

**Step one:** Re-extract the corrected records from the source system for the affected time window.

**Step two:** Append those corrected records to bronze. Never overwrite — append.

**Step three:** The pipeline picks up the new bronze rows on its next run, `apply_changes()` processes them, and silver corrects.

```python
# Step 1: Re-extract from source
corrected = (
    spark.read.format("jdbc")
        .option("url", "jdbc:your-source-db")
        .option("query", """
            SELECT order_id, customer_id, amount, status,
                   updated_at, 'U' as op
            FROM orders
            WHERE updated_at >= '2024-06-10'
            AND   updated_at <  '2024-06-12'
        """)
        .load()
        .withColumn("_ingested_at",   F.current_timestamp())
        .withColumn("_backfill_flag", F.lit(True))  # audit marker
)

# Step 2: APPEND to bronze — never overwrite
corrected.write.format("delta").mode("append").saveAsTable("catalog.schema.orders_bronze")

# Step 3: Nothing — next pipeline run handles the rest
```

**Why append and not overwrite?**

This is the principle that underpins the entire Medallion architecture. Bronze is your court of record. If you overwrite bronze, you destroy the evidence of what the source originally sent.

After the append, bronze contains both versions:

```
order_001 | amount=0  | updated_at=Mon | _ingested_at=Mon  ← bad original
order_001 | amount=150| updated_at=Wed | _ingested_at=Wed  ← correction appended today
```

`apply_changes()` with `sequence_by = "updated_at"` picks Wednesday's row as the winner for silver. Bronze retains both. Six months from now when an auditor asks "what did you receive from the source on Monday?", you can answer that question precisely — because you kept the evidence.

**Rule:** If the source fixed data in place without resending, re-extract from source, append to bronze, let the pipeline process it.

---

## Scenario Four: SCD Type 2 — Keeping Full History

So far we've discussed SCD Type 1 — where silver always shows the current state of a record. But many business domains require the full history of every change: what was the status of this order at every point in time?

DLT handles this with a single parameter change:

```python
dlt.apply_changes(
    target            = "orders_silver_history",
    source            = "orders_bronze",
    keys              = ["order_id"],
    sequence_by       = "updated_at",
    stored_as_scd_type= 2    # DLT auto-manages __START_AT, __END_AT, __IS_CURRENT
)
```

With `stored_as_scd_type=2`, instead of updating the existing row when a record changes, DLT closes the previous version (sets `__END_AT`) and inserts a new current version. The result:

```
order_001 | status=pending  | __START_AT=Mon | __END_AT=Tue   | __IS_CURRENT=false
order_001 | status=shipped  | __START_AT=Tue | __END_AT=null  | __IS_CURRENT=true
```

Querying current state:
```sql
SELECT * FROM orders_silver_history WHERE __END_AT IS NULL
```

Querying point-in-time state:
```sql
SELECT * FROM orders_silver_history
WHERE order_id = 'order_001'
  AND __START_AT <= '2024-06-11'
  AND (__END_AT > '2024-06-11' OR __END_AT IS NULL)
```

When SCD2 data needs correcting after a logic bug, the recovery is more surgical — you need to close the bad versions and insert corrected ones, not just MERGE. But the principle is the same: bronze is the source of truth, fix the logic, replay the window.

---

## Scenario Five: When Everything Is Wrong — Full Refresh

Sometimes the problem is widespread enough that surgical repair isn't practical. The silver rule was wrong from day one. Every row is affected. The backfill window isn't two days — it's the entire history.

For this, DLT provides Full Refresh:

- In the DLT UI: Pipeline → Full Refresh
- Via API: `POST /pipelines/{id}/updates` with `{"full_refresh": true}`

Full Refresh wipes the streaming table and replays the entire bronze history from the beginning, applying the current pipeline logic to every row.

This is powerful but expensive. On a large bronze table with years of history, a Full Refresh can take hours and generate significant compute costs. Use it only when surgical repair is genuinely impractical.

**Rule:** Full Refresh is the last resort, not the first tool. Always try a windowed backfill first.

---

## The Decision Tree

When silver goes wrong, ask these questions in order:

```
1. Did the pipeline crash or stop mid-run?
   YES → Do nothing. Next run resumes from checkpoint.

2. Did the pipeline succeed but apply wrong logic?
   YES → Fix the rule.
         Read affected window from bronze.
         Batch MERGE corrected rows into silver.

3. Did the source send bad data?
   │
   ├── Did source RESEND corrected records?
   │     YES → Do nothing. apply_changes() self-heals.
   │
   └── Did source fix in place, no resend?
         YES → Re-extract from source for the window.
               APPEND to bronze.
               Pipeline handles the rest.

4. Is the entire silver table wrong?
   YES → DLT Full Refresh. (Last resort — expensive.)
```

---

## What Changes When You Think This Way

The batch mindset asks: *what failed, and how do I re-run it?*

The streaming mindset asks: *what is the root cause, and what is the minimum intervention needed?*

Most of the time, the minimum intervention is significantly less work than a full re-run. A checkpoint resume is zero work. A CDC self-heal is zero work. A windowed backfill is a notebook that runs in minutes.

The other shift is in how you think about bronze. In batch, the source is the source — you go back to it every time. In a Medallion architecture, bronze IS your source for reprocessing. Its integrity is non-negotiable. Append always. Never overwrite. Keep the evidence.

That discipline is what makes the whole architecture recoverable — not just today, but two years from now when a new engineer inherits the pipeline and needs to understand what happened on a specific Monday morning.

---

## In Summary

| Scenario | Root Cause | Recovery |
|----------|-----------|---------|
| Pipeline crashed | Infra failure | Nothing — checkpoint resumes |
| Wrong logic in pipeline | Our code bug | Fix rule + batch MERGE from bronze window |
| Source resent via CDC | Source data bug, corrected | Nothing — `apply_changes()` self-heals |
| Source fixed in place, no resend | Source data bug, no CDC | Re-extract → append to bronze → pipeline runs |
| Entire table wrong | Widespread logic bug | DLT Full Refresh (last resort) |

---

The first time you watch a streaming pipeline self-correct after a source resend — no manual work, no re-run, silver just quietly becomes right on the next hourly trigger — you understand why the architecture is designed the way it is.

Bronze remembers everything. Silver stays correct. Gold stays trustworthy.

That's the whole contract.

---

*I'm a Data Engineer working on Databricks Lakehouses. If you're on a similar journey from batch to streaming, feel free to connect.*

\#Databricks #DataEngineering #DeltaLake #MedallionArchitecture #ApacheSpark #CDC #StreamingData #DataArchitecture #Lakehouse

---

That's approximately 2,200 words — around 12–15 minutes to read depending on pace. Want me to add a real-world war story intro to make it more personal, or adjust the tone in any section?