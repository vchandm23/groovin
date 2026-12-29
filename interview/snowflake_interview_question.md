# 50 Scenario-Based Snowflake Interview Questions & Answers

> Source: DataMasterClub — 10-page carousel  
> Images saved in `img/` folder (snowflake_q01_05.png … snowflake_q46_50.png)

---

## Table of Contents

| Topic | Questions |
|---|---|
| Fundamentals | Q1–Q5 |
| Data Loading (COPY INTO, Snowpipe, Stages) | Q6–Q10, Q41–Q42 |
| Incremental Loading & CDC (Streams, Tasks, Merge) | Q11–Q12, Q17, Q21–Q25, Q49 |
| Deduplication & Data Quality | Q13, Q16, Q27–Q28, Q40, Q45 |
| Time Travel, Cloning & Recovery | Q14, Q18–Q19, Q46–Q47 |
| Query Optimisation | Q15, Q20, Q35, Q39 |
| Semi-structured Data (JSON, VARIANT) | Q31–Q32 |
| Window Functions & Analytics | Q33–Q34 |
| Micro-partitioning & Clustering | Q36–Q37 |
| Caching | Q7, Q38 |
| Data Sharing & Security | Q43 |
| Cost Control & Best Practices | Q48, Q50 |
| UPSERT / MERGE | Q29 |
| NULL Handling | Q30 |
| Monitoring | Q44 |

---

![Page 1](img/snowflake_q01_05.png)

---

## Q1. What is Snowflake?

**Answer:** Snowflake is a cloud-based data warehouse platform used to store, process, and analyse large volumes of data. It supports SQL, scales easily, and runs on AWS, Azure, and GCP.

**Extended explanation:**

Snowflake is a fully managed SaaS data platform — you do not install or manage any infrastructure. Key differentiators:

- **Multi-cloud native:** runs identically on AWS, Azure, GCP. You choose the region/cloud at account creation.
- **Storage and compute are separated:** you pay for each independently. Storage is billed like S3/Blob (compressed columnar files). Compute (Virtual Warehouses) is billed per second when running.
- **SQL-first:** standard ANSI SQL with extensions for semi-structured data (VARIANT, FLATTEN).
- **Automatic optimisation:** no manual vacuuming, indexing, or partition management.

```mermaid
graph LR
    A[Your Data Sources] --> B[Snowflake]
    B --> C[AWS / Azure / GCP]
    B --> D[SQL Queries]
    B --> E[BI Tools / dbt / Python]
```

> **Exam tip:** Explain Snowflake with a real project example — its architecture, its cloud, and what business problem it solved.

---

## Q2. Why Do We Use Snowflake?

**Answer:**
- Consolidate data from multiple sources.
- Run high-performance analytical queries.
- Scale compute and storage independently.
- Support real-time and batch data processing.

**Extended explanation:**

| Need | Snowflake capability |
|---|---|
| Multiple data sources | COPY INTO, Snowpipe, Kafka connector, dbt |
| Fast analytics | Columnar storage + result cache + MPP execution |
| Variable workloads | Resize warehouse or add clusters on demand |
| Real-time | Snowpipe for continuous micro-batch ingestion |
| Governance | Column masking, row-level security, data sharing |

---

## Q3. Key Terms

| Term | Meaning |
|---|---|
| **Virtual Warehouse** | Compute resource that executes SQL queries. Can be sized XS–6XL. Billed per second. |
| **Stage** | Location to store data files — Internal (Snowflake-managed S3) or External (your S3/GCS/Blob). |
| **Snowpipe** | Automated, continuous data ingestion triggered by file arrival events. |
| **Streams** | Track changes (INSERT / UPDATE / DELETE) on a table for CDC processing. |

```mermaid
graph TD
    Files["Data Files (CSV/JSON/Parquet)"] --> Stage["Stage (Internal or External)"]
    Stage -->|"COPY INTO (manual/scheduled)"| Table["Snowflake Table"]
    Stage -->|"Snowpipe (automated)"| Table
    Table --> Stream["Stream (CDC changes)"]
    Stream --> Task["Task (scheduled processing)"]
    Task -->|MERGE| Target["Target Table"]
```

---

## Q4. How to Load Data into Snowflake (GCS Example)?

**Steps:**
1. Create a Storage Integration with GCS.
2. Create an External Stage pointing to the GCS bucket.
3. Load data using COPY INTO.

```sql
-- Step 1: Storage Integration
CREATE STORAGE INTEGRATION gcs_int
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'GCS'
  ENABLED = TRUE
  STORAGE_ALLOWED_LOCATIONS = ('gcs://your-bucket/');

-- Step 2: External Stage
CREATE STAGE my_gcs_stage
  URL = 'gcs://your-bucket/data/'
  STORAGE_INTEGRATION = gcs_int
  FILE_FORMAT = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"');

-- Step 3: Load data
COPY INTO customer_raw
FROM @gcs_stage
FILE_FORMAT = (TYPE = 'CSV');
```

**Extended explanation:** The Storage Integration stores the GCP service account credentials securely inside Snowflake — you never hard-code keys. After creating the integration, Snowflake provides a GCS service account email that you grant Storage Object Viewer access to in GCP IAM.

---

## Q5. Snowflake 3-Layer Architecture

**Answer:** Snowflake has three main layers:

```mermaid
graph LR
    CS["☁️ Cloud Services Layer\n─────────────────\n• Authentication\n• Query Optimisation\n• Metadata & Security"]
    CL["⚙️ Compute Layer\nVirtual Warehouse\n─────────────────\n• Executes SQL\n• Scalable Compute\n• Multiple Sizes"]
    DB["🗄️ Database Storage Layer\n─────────────────\n• Stores Data\n• Columnar Storage\n• Automatic Management"]

    CS --> CL --> DB
```

| Layer | Role | Billed? |
|---|---|---|
| Cloud Services | Brain — parsing, optimisation, security, metadata | Only if > 10% of compute |
| Compute (VW) | Muscle — executes queries, loads data | Per second while running |
| Storage | Data at rest — micro-partitioned columnar files | Per TB per month |

**Key insight:** Because layers are separated, you can run 10 different warehouses against the same storage simultaneously, with no contention.

---

![Page 2](img/snowflake_q06_10.png)

---

## Q6. Difference Between Scaling Up and Scaling Out?

| | Scaling Up | Scaling Out |
|---|---|---|
| **What it does** | Increases warehouse size (XS → S → M → L → XL) | Adds warehouse clusters (Multi-Cluster Warehouse) |
| **Use case** | Complex, memory-intensive queries | High concurrency — many users queuing |
| **Effect** | More compute per query | More parallel queries served |
| **Cost** | Higher per-warehouse credit rate | More warehouses running simultaneously |

```mermaid
graph TD
    A[Query Performance Problem] --> B{What is the bottleneck?}
    B -->|Single query slow / memory spill| C[Scale UP\nIncrease warehouse size]
    B -->|Many users queuing / concurrency| D[Scale OUT\nAdd clusters - Multi-Cluster WH]
```

**Extended explanation:** Scaling up gives each query more nodes and memory — good for large joins, heavy aggregations. Scaling out spins up additional identical warehouses behind a load balancer — good for 50+ concurrent users all running moderate queries.

---

## Q7. A Query Runs Faster the Second Time. Why?

**Three cache layers explain this:**

```mermaid
graph TD
    Q[Query Submitted] --> RC{Result Cache\nhit?}
    RC -->|Yes - identical SQL + same data| R1[Return instantly\nfrom Cloud Services]
    RC -->|No| WC{Warehouse Cache\nhit?}
    WC -->|Yes - table blocks in memory| R2[Return from\nwarehouse memory]
    WC -->|No| S[Scan Storage\nmicro-partitions]
    S --> MO[Metadata Optimisation\nskip irrelevant partitions]
    MO --> R3[Return result]
```

| Cache | Stored where | Valid for | Requires same warehouse? |
|---|---|---|---|
| **Result Cache** | Cloud Services layer | 24 hours (if data unchanged) | No — any warehouse benefits |
| **Warehouse Cache** | Virtual Warehouse memory | While WH is running | Yes — same WH must be active |
| **Metadata** | Cloud Services | Always | No |

**Exam tip:** Result Cache is the most dramatic — a complex query that took 5 minutes returns in milliseconds on second run if the underlying data has not changed and the SQL text is identical.

---

## Q8. You Receive 100 GB of CSV Files Daily in GCS. How Would You Load Them?

**Steps:**
1. Create a Storage Integration with GCS.
2. Configure an External Stage.
3. Define a CSV File Format.
4. Load files using COPY INTO.
5. Validate loaded records and capture rejected records.

```sql
-- File format
CREATE FILE FORMAT csv_fmt
  TYPE = 'CSV'
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  NULL_IF = ('NULL', 'null', '')
  EMPTY_FIELD_AS_NULL = TRUE
  SKIP_HEADER = 1;

-- Load with error capture
COPY INTO orders_raw
FROM @gcs_orders_stage
FILE_FORMAT = (FORMAT_NAME = 'csv_fmt')
ON_ERROR = 'CONTINUE'           -- skip bad rows, don't fail the job
PURGE = FALSE;                   -- keep files in stage after load

-- Review rejected records
SELECT * FROM TABLE(VALIDATE(orders_raw, JOB_ID => '_last'));
```

**Extended explanation:** For daily 100 GB loads, consider using **Snowpipe** with GCS notifications instead of scheduled COPY INTO — it triggers automatically as each file lands, reducing latency and spreading the load through the day rather than one large batch.

---

## Q9. Difference Between COPY INTO and Snowpipe?

| | COPY INTO | Snowpipe |
|---|---|---|
| **Trigger** | Manual or scheduled (Task/dbt) | Automatic — file arrival event |
| **Compute** | Uses your Virtual Warehouse | Snowflake-managed serverless compute |
| **Latency** | Batch — minutes to hours | Near real-time — seconds to minutes |
| **Use case** | Bulk / scheduled ingestion | Continuous / streaming ingestion |
| **Cost model** | Warehouse credits | Snowpipe-specific credit rate |
| **File tracking** | Manual — you manage which files to load | Automatic — Snowpipe tracks loaded files |

```mermaid
flowchart LR
    F[Files land in Stage] --> D{Ingestion pattern?}
    D -->|Scheduled batch| CI["COPY INTO\n(Virtual Warehouse)"]
    D -->|Continuous / event-driven| SP["Snowpipe\n(Serverless + SQS/GCS notification)"]
    CI --> T[Target Table]
    SP --> T
```

---

## Q10. Your COPY INTO Fails Because Some Records Contain Invalid Data. What Would You Do?

**Steps:**
1. Check the file format (delimiter, data types, null handling).
2. Review the COPY command options (`ON_ERROR = 'CONTINUE'`).
3. Validate the file using `VALIDATION_MODE = 'RETURN_ERRORS'`.
4. Check the rejected records and identify the bad data.
5. Correct the source data or parsing rules and reload the files.

```sql
-- Step 1: Dry-run validation — no data loaded
COPY INTO orders_raw
FROM @my_stage
FILE_FORMAT = (FORMAT_NAME = 'csv_fmt')
VALIDATION_MODE = 'RETURN_ERRORS';

-- Step 2: Load with error tolerance
COPY INTO orders_raw
FROM @my_stage
FILE_FORMAT = (FORMAT_NAME = 'csv_fmt')
ON_ERROR = 'CONTINUE';          -- ABORT_STATEMENT | CONTINUE | SKIP_FILE

-- Step 3: Inspect errors
SELECT * FROM TABLE(VALIDATE(orders_raw, JOB_ID => '_last'));
```

---

![Page 3](img/snowflake_q11_15.png)

---

## Q11. How Would You Implement Incremental Loading in Snowflake?

**Answer:** Use Streams + Tasks + MERGE.

```mermaid
flowchart TD
    SRC[Source Table\nupdated continuously] --> STR["Stream\n(captures INSERT/UPDATE/DELETE)"]
    STR --> TSK["Task\n(runs on schedule / AFTER parent task)"]
    TSK -->|MERGE statement| TGT[Target / Silver Table]
    TGT --> STR2["Optional downstream Stream\nfor next layer"]
```

```sql
-- Stream on source
CREATE STREAM orders_stream ON TABLE orders_raw;

-- Task to process changes
CREATE TASK process_orders_task
  WAREHOUSE = compute_wh
  SCHEDULE = '5 MINUTE'
  WHEN SYSTEM$STREAM_HAS_DATA('orders_stream')
AS
MERGE INTO orders_silver t
USING (
  SELECT * FROM orders_stream
) s ON t.order_id = s.order_id
WHEN MATCHED AND s.METADATA$ACTION = 'DELETE' THEN DELETE
WHEN MATCHED AND s.METADATA$ACTION = 'INSERT' THEN
  UPDATE SET t.amount = s.amount, t.updated_at = s.updated_at
WHEN NOT MATCHED AND s.METADATA$ACTION = 'INSERT' THEN
  INSERT (order_id, amount, updated_at) VALUES (s.order_id, s.amount, s.updated_at);

ALTER TASK process_orders_task RESUME;
```

**Extended explanation:** `SYSTEM$STREAM_HAS_DATA()` is critical — it prevents the Task from running (and burning credits) when there are no changes to process.

---

## Q12. Difference Between Snowpipe and COPY INTO?

**Snowpipe** is an automated, continuous loading pipeline — files are ingested as they arrive.  
**COPY INTO** is a manual or scheduled bulk load command — you run it on demand or via a Task.

> See Q9 for the full comparison table and diagram.

---

## Q13. How Would You Handle Duplicate Records in Snowflake?

**Two approaches:**

**Option A — ROW_NUMBER() deduplication:**
```sql
-- Keep only the latest record per business key
SELECT * FROM (
  SELECT *,
    ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC) AS rn
  FROM customers_raw
)
WHERE rn = 1;
```

**Option B — MERGE with business key (upsert pattern):**
```sql
MERGE INTO customers_clean t
USING customers_raw s
ON t.customer_id = s.customer_id
WHEN MATCHED THEN
  UPDATE SET t.name = s.name, t.updated_at = s.updated_at
WHEN NOT MATCHED THEN
  INSERT (customer_id, name, updated_at)
  VALUES (s.customer_id, s.name, s.updated_at);
```

**Extended explanation:** ROW_NUMBER is best for a one-time deduplication of a table with historical data. MERGE is best as an ongoing pattern in a pipeline — each load run is idempotent.

---

## Q14. What is Time Travel in Snowflake?

**Answer:** Time Travel allows you to query or restore data from a previous point in time within the retention period.

```mermaid
timeline
    title Time Travel Window
    section Past
        Data deleted or updated : Table still queryable at this point
    section Now
        Current state : Default query returns this
    section Future
        Beyond retention : Data purged - cannot recover
```

```sql
-- Query data as it was 1 hour ago
SELECT * FROM orders AT (OFFSET => -3600);

-- Query data at a specific timestamp
SELECT * FROM orders AT (TIMESTAMP => '2026-11-01 09:00:00'::TIMESTAMP);

-- Query using a query ID (before that query ran)
SELECT * FROM orders BEFORE (STATEMENT => '<query_id>');

-- Restore a dropped table
UNDROP TABLE orders;

-- Clone a table to its state 1 day ago
CREATE TABLE orders_yesterday CLONE orders
  AT (OFFSET => -86400);
```

| Edition | Max retention |
|---|---|
| Standard | 1 day |
| Enterprise+ | 90 days |

> **Exam tip:** Use Time Travel to recover accidentally deleted or updated data. Pair with UNDROP for dropped tables/schemas/databases.

---

## Q15. How Would You Optimize a Slow Query in Snowflake?

**Checklist:**

```mermaid
flowchart TD
    S[Slow Query] --> QP[1. Check Query Profile\nin Snowflake UI]
    QP --> B{Bottleneck?}
    B -->|TableScan large| CL[2. Add filters to prune\nmicro-partitions]
    B -->|Spill to disk| UP[3. Resize warehouse\n- more memory]
    B -->|Join explosion| JN[4. Fix join keys\ncheck row multiplication]
    B -->|No pruning| CK[5. Consider Clustering Key\non high-cardinality filter columns]
    CL & UP & JN & CK --> SC[6. SELECT only required columns\nno SELECT *]
```

**Practical steps:**
1. **Query Profile** — Snowflake UI → History → click query → Profile tab. Look for: `Bytes Scanned`, `Spill to Local/Remote`, `Rows Produced` exploding at a join.
2. **Filter pushdown** — always filter on partition-prunable columns (date, region) before joining.
3. **Clustering key** — if the same column always appears in WHERE/JOIN and the table is > 1 TB.
4. **Column pruning** — never `SELECT *` in production pipelines.
5. **Warehouse resize** — if spilling to disk, go up one size.

---

![Page 4](img/snowflake_q16_20.png)

---

## Q16. How Would You Approach Data Quality in Snowflake?

**Four-layer approach:**

```mermaid
flowchart LR
    L[Load] -->|ON_ERROR + VALIDATION_MODE| V[Validate at ingest]
    V -->|NOT NULL, CHECK constraints| C[Enforce constraints]
    C -->|Alerts + Observability| M[Monitor ongoing]
    M -->|DQ pipeline / quarantine table| R[Remediate bad records]
```

```sql
-- NOT NULL and CHECK constraints
ALTER TABLE orders ADD CONSTRAINT chk_amount CHECK (amount > 0);
ALTER TABLE orders ALTER COLUMN customer_id SET NOT NULL;

-- Alert when null rate exceeds threshold
CREATE ALERT dq_null_alert
  WAREHOUSE = monitor_wh
  SCHEDULE = '1 HOUR'
  IF (EXISTS (
    SELECT 1 FROM orders
    WHERE order_date IS NULL
    HAVING COUNT(*) > 100
  ))
  THEN CALL SYSTEM$SEND_EMAIL(...);

-- Quarantine bad records
INSERT INTO orders_quarantine
SELECT *, CURRENT_TIMESTAMP() AS flagged_at, 'NULL order_date' AS reason
FROM orders_raw
WHERE order_date IS NULL;
```

---

## Q17. What is Snowflake Streams and How Do You Use It?

**Answer:**
- Streams track changes (INSERT, UPDATE, DELETE) in tables.
- Used for CDC (Change Data Capture).
- Pair with Tasks to process incremental data.

**How it works:**

```mermaid
sequenceDiagram
    participant App as Application
    participant Src as Source Table
    participant Str as Stream
    participant Tsk as Task (scheduled)
    participant Tgt as Target Table

    App->>Src: INSERT / UPDATE / DELETE
    Src->>Str: Change recorded with METADATA$ACTION
    Tsk->>Str: Reads unconsumed changes
    Tsk->>Tgt: MERGE changes into target
    Str->>Str: Offset advances (changes consumed)
```

```sql
-- Stream columns added automatically
SELECT
  order_id,
  amount,
  METADATA$ACTION,      -- 'INSERT' or 'DELETE'
  METADATA$ISUPDATE,    -- TRUE for UPDATE (appears as DELETE + INSERT pair)
  METADATA$ROW_ID       -- unique row identifier
FROM orders_stream;
```

**Key gotcha:** An UPDATE in Snowflake appears as two rows in a standard stream — a DELETE of the old row and an INSERT of the new row. `METADATA$ISUPDATE = TRUE` on both.

---

## Q18. How Would You Recover Data if a Table is Accidentally Deleted?

```sql
-- Option 1: UNDROP (table was dropped)
UNDROP TABLE orders;
UNDROP SCHEMA sales;
UNDROP DATABASE prod_db;

-- Option 2: Time Travel query to verify data before restore
SELECT COUNT(*) FROM orders AT (OFFSET => -3600);

-- Option 3: Restore data into a new table, then swap
CREATE TABLE orders_restored CLONE orders
  BEFORE (STATEMENT => '<drop_statement_query_id>');

ALTER TABLE orders_restored SWAP WITH orders;
```

> **Exam tip:** Know both Time Travel (query/clone at a past point) and UNDROP (restore a dropped object). They serve different recovery scenarios.

---

## Q19. What is Zero-Copy Cloning in Snowflake?

**Answer:** It allows you to create a clone of a database, schema, or table **without physically copying any data**. Both original and clone share the same underlying micro-partitions until changes are made — then copy-on-write kicks in.

```mermaid
graph LR
    O[Original Table\nMicro-partitions: A B C D]
    C[Clone Table\nPoints to same: A B C D]
    O -.->|Shared storage| MP[(Micro-partitions\nA B C D)]
    C -.->|Shared storage| MP
    C -->|Write to clone| NP[(New partition E\nonly in clone)]
```

```sql
-- Clone a table instantly (no data copied)
CREATE TABLE orders_dev CLONE orders_prod;

-- Clone with Time Travel — dev environment from yesterday's state
CREATE TABLE orders_uat CLONE orders_prod
  AT (OFFSET => -86400);

-- Clone entire database for a test environment
CREATE DATABASE dev_db CLONE prod_db;
```

**Use cases:** dev/test environments, A/B testing on data, quick backup before a risky transformation.

---

## Q20. How Would You Optimize a Slow Running Query in Snowflake?

Same core checklist as Q15 — extended with join-specific guidance:

```sql
-- Use Query Profile to identify bottleneck
-- Then apply:

-- 1. Aggressive filtering before joins
WITH filtered_orders AS (
  SELECT order_id, customer_id, amount
  FROM orders
  WHERE order_date >= '2026-01-01'   -- prunes micro-partitions
    AND status = 'COMPLETED'
)
SELECT c.name, SUM(o.amount)
FROM filtered_orders o
JOIN customers c ON o.customer_id = c.customer_id
GROUP BY c.name;

-- 2. Use CLUSTER BY for repeatedly filtered large tables
ALTER TABLE orders CLUSTER BY (order_date, status);

-- 3. Consider result cache — ensure identical SQL text for repeated queries
```

---

![Page 5](img/snowflake_q21_25.png)

---

## Q21. Difference Between Standard Stream and Append-Only Stream?

| | Standard Stream | Append-Only Stream |
|---|---|---|
| **Tracks** | INSERT, UPDATE, DELETE | INSERT only |
| **Use case** | Full CDC — source has updates/deletes | Insert-only workloads (logs, events) |
| **Complexity** | Higher — handle DELETE+INSERT pairs for UPDATEs | Simpler — every row is new |
| **Performance** | Slightly heavier | Lightweight |

```sql
-- Standard stream (default)
CREATE STREAM orders_stream ON TABLE orders;

-- Append-only stream (lighter, insert-only source)
CREATE STREAM events_stream ON TABLE events
  APPEND_ONLY = TRUE;
```

**When to choose append-only:** clickstream, IoT sensor data, audit logs — any table where rows are only ever added, never updated or deleted.

---

## Q22. Your Task is Not Executing Even Though Scheduled. How Would You Troubleshoot?

**Checklist:**

```mermaid
flowchart TD
    P[Task not running] --> S1[1. Is task SUSPENDED?]
    S1 -->|Yes| S1A[ALTER TASK t RESUME]
    S1 -->|No| S2[2. Check CRON expression\nin SHOW TASKS]
    S2 --> S3[3. Is the warehouse available?\nNot suspended / sized correctly?]
    S3 --> S4[4. Check task owner permissions\nUSAGE on warehouse, table privileges]
    S4 --> S5[5. Review task history and error]
```

```sql
-- Check task status
SHOW TASKS LIKE 'process_orders%';

-- View execution history and errors
SELECT *
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
  TASK_NAME => 'process_orders_task',
  SCHEDULED_TIME_RANGE_START => DATEADD('hour', -24, CURRENT_TIMESTAMP())
))
ORDER BY SCHEDULED_TIME DESC;

-- Resume a suspended task
ALTER TASK process_orders_task RESUME;
```

---

## Q23. Execute Task B Only After Task A Completes. How Would You Implement It?

**Use task dependency with AFTER clause (Task Graph / DAG):**

```mermaid
graph LR
    A[Task A\nScheduled every 5 min] -->|AFTER Task A| B[Task B\nRuns after A succeeds]
    B -->|AFTER Task B| C[Task C\nRuns after B succeeds]
```

```sql
-- Root task (scheduled)
CREATE TASK task_a
  WAREHOUSE = compute_wh
  SCHEDULE = '5 MINUTE'
AS
INSERT INTO audit_table VALUES ('TASK A STARTED', CURRENT_TIMESTAMP());

-- Child task (triggered by task_a completion)
CREATE TASK task_b
  WAREHOUSE = compute_wh
  AFTER task_a               -- this is the dependency declaration
AS
INSERT INTO audit_table VALUES ('TASK B COMPLETED', CURRENT_TIMESTAMP());

-- Resume child first, then root
ALTER TASK task_b RESUME;
ALTER TASK task_a RESUME;
```

> **Exam tip:** Always resume child tasks before the root task. The root task controls the schedule; child tasks fire on successful completion of their parent.

---

## Q24. Your CDC Pipeline Processes the Same Customer Multiple Times. How Would You Handle Duplicates?

**Three-layer deduplication strategy:**

```sql
-- Layer 1: Use a business key in MERGE (not surrogate key)
MERGE INTO customers_silver t
USING customers_stream s
ON t.customer_id = s.customer_id    -- business key

-- Layer 2: ROW_NUMBER to keep only the latest per batch
USING (
  SELECT *,
    ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC) AS rn
  FROM customers_stream
  WHERE rn = 1
) s ON t.customer_id = s.customer_id

-- Layer 3: Idempotent MERGE handles reruns safely
WHEN MATCHED THEN UPDATE SET ...
WHEN NOT MATCHED THEN INSERT ...;
```

---

## Q25. How Would You Reflect a Delete Operation from the Source in the Target Table?

**Two patterns:**

**Pattern A — Hard delete via standard stream:**
```sql
MERGE INTO target t
USING source_stream s ON t.id = s.id
WHEN MATCHED AND s.METADATA$ACTION = 'DELETE'
  AND s.METADATA$ISUPDATE = FALSE   -- true delete, not the delete-half of an update
  THEN DELETE
WHEN MATCHED AND s.METADATA$ACTION = 'INSERT'
  THEN UPDATE SET t.col = s.col
WHEN NOT MATCHED AND s.METADATA$ACTION = 'INSERT'
  THEN INSERT ...;
```

**Pattern B — Soft delete (keep history):**
```sql
MERGE INTO target t
USING source_stream s ON t.id = s.id
WHEN MATCHED AND s.METADATA$ACTION = 'DELETE'
  THEN UPDATE SET t.is_deleted = TRUE, t.deleted_at = CURRENT_TIMESTAMP()
```

**When to use soft delete:** when downstream systems or auditors need to see that a record existed, or when you need to retain historical data for Time Travel / reporting purposes.

---

![Page 6](img/snowflake_q26_30.png)

---

## Q26. Your Task Failed Midway. How Would You Recover and Handle It?

```mermaid
flowchart TD
    F[Task Failed] --> H[1. Check task history\nfor error details]
    H --> I[2. Identify failed SQL\nand root cause]
    I --> X[3. Fix the issue]
    X --> D{Was data partially written?}
    D -->|Yes| R[4. Use Time Travel to revert\nor re-run idempotent MERGE]
    D -->|No| RE[4. Resume or re-run task]
    R & RE --> P[5. Design pipeline as idempotent\nto avoid duplicates on rerun]
```

```sql
-- Find failure details
SELECT *
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
  TASK_NAME => 'my_task',
  ERROR_ONLY => TRUE
))
ORDER BY SCHEDULED_TIME DESC
LIMIT 10;

-- Revert partial write using Time Travel
CREATE OR REPLACE TABLE orders AS
SELECT * FROM orders BEFORE (STATEMENT => '<failed_query_id>');

-- Resume task after fix
ALTER TASK my_task RESUME;
```

**Key principle:** Design all pipeline steps as **idempotent** — running them twice should produce the same result as running once. MERGE is naturally idempotent; INSERT is not.

---

## Q27. You Have Duplicate Customer Records. How Would You Retain Only the Latest?

```sql
-- Identify duplicates with ROW_NUMBER
SELECT * FROM (
  SELECT *,
    ROW_NUMBER() OVER (
      PARTITION BY customer_id
      ORDER BY updated_at DESC
    ) AS rn
  FROM customers
)
WHERE rn = 1;

-- Using Snowflake QUALIFY clause (cleaner syntax)
SELECT * FROM customers
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY customer_id
  ORDER BY updated_at DESC
) = 1;
```

**Extended explanation:** `QUALIFY` is Snowflake-native syntax that filters window function results inline — equivalent to wrapping in a subquery with `WHERE rn = 1` but far more readable.

---

## Q28. You Have OLD_CUSTOMERS and NEW_CUSTOMERS. How Would You Identify New and Updated Records?

```sql
-- New records: in NEW but not in OLD
SELECT n.*
FROM new_customers n
LEFT JOIN old_customers o ON n.customer_id = o.customer_id
WHERE o.customer_id IS NULL;

-- Updated records: in both, but NEW has a more recent updated_at
SELECT n.*
FROM new_customers n
JOIN old_customers o ON n.customer_id = o.customer_id
WHERE n.updated_at > o.updated_at;

-- Combined — all changes in one query
SELECT
  n.customer_id,
  CASE
    WHEN o.customer_id IS NULL THEN 'NEW'
    WHEN n.updated_at > o.updated_at THEN 'UPDATED'
  END AS change_type,
  n.*
FROM new_customers n
LEFT JOIN old_customers o ON n.customer_id = o.customer_id
WHERE o.customer_id IS NULL OR n.updated_at > o.updated_at;
```

---

## Q29. You Need to Implement an UPSERT Operation. Which Snowflake Command?

**Use MERGE:**

```sql
MERGE INTO target t
USING source s ON t.id = s.id
WHEN MATCHED THEN
  UPDATE SET
    t.name       = s.name,
    t.updated_at = s.updated_at
WHEN NOT MATCHED THEN
  INSERT (id, name, updated_at)
  VALUES (s.id, s.name, s.updated_at);
```

**Extended explanation:** MERGE is atomic — it either completes entirely or rolls back. It is the idiomatic Snowflake pattern for upserts and CDC processing. Unlike some databases, Snowflake MERGE also supports `WHEN NOT MATCHED BY SOURCE THEN DELETE` to remove rows no longer in the source.

---

## Q30. Your Source Contains NULL Values. How Would You Replace Them With Default Values?

```sql
-- COALESCE: returns first non-NULL value
SELECT
  COALESCE(customer_name, 'Unknown')   AS customer_name,
  COALESCE(region, 'GLOBAL')           AS region,
  COALESCE(amount, 0)                  AS amount
FROM customers;

-- IFNULL: shorthand for two-argument COALESCE
SELECT IFNULL(customer_name, 'Unknown') AS customer_name
FROM customers;

-- NVL: Oracle-compatible alias for IFNULL in Snowflake
SELECT NVL(customer_name, 'Unknown') AS customer_name
FROM customers;

-- Handle NULLs at load time (FILE_FORMAT)
CREATE FILE FORMAT csv_null_fmt
  TYPE = 'CSV'
  NULL_IF = ('NULL', 'null', '', 'N/A')
  EMPTY_FIELD_AS_NULL = TRUE;
```

> **Exam tip:** Use `COALESCE()` to replace NULL with a default value. It works across all data types and can chain multiple fallbacks: `COALESCE(col1, col2, 'default')`.

---

![Page 7](img/snowflake_q31_35.png)

---

## Q31. You Receive Nested JSON Data. How Would You Extract Customer Information?

```sql
-- Raw JSON stored in VARIANT column
-- Example document: {"customer_id": "C001", "data": {"name": "Alice", "city": "Delhi"}}

SELECT
  src:customer_id::STRING          AS customer_id,
  src:data:name::STRING            AS customer_name,
  src:data:city::STRING            AS city
FROM raw_json;

-- Flatten top-level keys
SELECT
  f.key,
  f.value::STRING
FROM raw_json,
LATERAL FLATTEN(input => src) f;
```

**Extended explanation:**
- `src:field` — colon notation navigates JSON paths.
- `::STRING`, `::NUMBER` — cast the VARIANT value to a typed column.
- `LATERAL FLATTEN` — explodes nested arrays or objects into rows.
- Always cast VARIANT columns to concrete types before aggregating — `SUM(src:amount)` will not work; `SUM(src:amount::NUMBER)` will.

---

## Q32. Your JSON Contains an Array of Products. How Would You Convert It Into Rows?

```sql
-- Raw: {"customer_id": "C001", "products": ["iPhone", "iPad", "MacBook"]}

SELECT
  r.data:customer_id::STRING   AS customer_id,
  f.value::STRING              AS product_name
FROM raw_orders r,
LATERAL FLATTEN(input => r.data:products) f;

-- With index (position in array)
SELECT
  r.data:customer_id::STRING   AS customer_id,
  f.index                      AS product_position,
  f.value::STRING              AS product_name
FROM raw_orders r,
LATERAL FLATTEN(input => r.data:products) f;
```

```mermaid
graph LR
    J["JSON Row\ncustomer_id: C001\nproducts: [iPhone, iPad, MacBook]"]
    -->|LATERAL FLATTEN| R1[C001 | iPhone]
    J --> R2[C001 | iPad]
    J --> R3[C001 | MacBook]
```

---

## Q33. Find the Top Three Highest-Paid Employees in Each Department. How?

```sql
-- Using DENSE_RANK with QUALIFY (Snowflake-native)
SELECT *
FROM employees
QUALIFY DENSE_RANK() OVER (
  PARTITION BY department
  ORDER BY salary DESC
) <= 3;

-- Using ROW_NUMBER (strict top 3, ties broken arbitrarily)
SELECT *
FROM employees
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY department
  ORDER BY salary DESC
) <= 3;
```

| Function | Tie handling | Use when |
|---|---|---|
| `DENSE_RANK()` | Ties share rank, no gap | Business requires exact top-N salaries |
| `RANK()` | Ties share rank, gap after | Standard ranking with gaps |
| `ROW_NUMBER()` | Ties broken arbitrarily | Need exactly N rows, tie-breaking ok |

---

## Q34. Business Wants Daily, Weekly, and Monthly Sales Reports. How Would You Implement Them?

```sql
-- Daily
SELECT
  DATE_TRUNC('DAY', order_date)   AS day,
  SUM(amount)                      AS total_sales
FROM orders
GROUP BY 1
ORDER BY 1;

-- Weekly
SELECT
  DATE_TRUNC('WEEK', order_date)  AS week_start,
  SUM(amount)                      AS total_sales
FROM orders
GROUP BY 1
ORDER BY 1;

-- Monthly
SELECT
  DATE_TRUNC('MONTH', order_date) AS month,
  SUM(amount)                      AS total_sales
FROM orders
GROUP BY 1
ORDER BY 1;

-- All three levels in one query using GROUPING SETS
SELECT
  DATE_TRUNC('DAY', order_date)   AS day,
  DATE_TRUNC('WEEK', order_date)  AS week,
  DATE_TRUNC('MONTH', order_date) AS month,
  SUM(amount)                      AS total_sales
FROM orders
GROUP BY GROUPING SETS (
  (DATE_TRUNC('DAY', order_date)),
  (DATE_TRUNC('WEEK', order_date)),
  (DATE_TRUNC('MONTH', order_date))
);
```

---

## Q35. Your Query Scans a Huge Table Even Though You Need Only One Month's Data. What Would You Do?

**Problem:** Applying a function to the filter column prevents micro-partition pruning.

```sql
-- BAD: function on filter column disables pruning
SELECT * FROM orders
WHERE MONTH(order_date) = 11 AND YEAR(order_date) = 2026;

-- GOOD: range filter on the column enables pruning
SELECT * FROM orders
WHERE order_date >= '2026-11-01'
  AND order_date <  '2026-12-01';
```

```mermaid
graph TD
    Q[Query with date range filter] --> MP[Snowflake checks\nmicro-partition metadata]
    MP -->|min/max outside range| SKIP[Skip partition\n- not scanned]
    MP -->|min/max overlaps range| SCAN[Scan partition]
    SKIP --> FAST[Fast query\nlow bytes scanned]
    SCAN --> FAST
```

**Additional tips:**
- If `order_date` is frequently filtered, add it as a **clustering key**: `ALTER TABLE orders CLUSTER BY (order_date)`.
- Avoid `CAST()`, `TO_DATE()`, `SUBSTR()` on the filter column — these disable pruning.
- Check `Partitions Scanned` vs `Partitions Total` in Query Profile to confirm pruning is happening.

---

![Page 8](img/snowflake_q36_40.png)

---

## Q36. What is Micro-partitioning and How Does It Improve Query Performance?

**Answer:** Snowflake automatically divides table data into small units called micro-partitions (typically ~50–500 MB compressed). It stores metadata (min/max values, row count, etc.) for each. The query engine uses this metadata to skip irrelevant partitions (partition pruning), which improves performance.

```mermaid
graph TD
    T[Large Table\n100 billion rows] --> P1["Micro-partition 1\ndate: 2026-01-01 to 2026-01-15\nregion: APAC\nrows: 2M"]
    T --> P2["Micro-partition 2\ndate: 2026-01-16 to 2026-01-31\nregion: EMEA\nrows: 2M"]
    T --> P3["Micro-partition 3\ndate: 2026-02-01 to 2026-02-15\nregion: AMERICAS\nrows: 2M"]
    Q["Query: WHERE date >= '2026-02-01'"] --> META[Check metadata]
    META --> SKIP1[Skip P1]
    META --> SKIP2[Skip P2]
    META --> READ[Read P3]
```

**Key facts:**
- Micro-partitions are immutable — DML creates new partitions, old ones are marked for deletion.
- Each partition is compressed and stored in Snowflake's internal storage (columnar format).
- Metadata is stored in the Cloud Services layer — no warehouse needed to plan pruning.
- Columns within a partition are stored separately — selecting 3 columns out of 100 reads only 3 columns' data.

---

## Q37. Your Large Table Has Billions of Records. Should You Always Create a Clustering Key?

**Answer: No — clustering key is not always required.**

**Use it when:**
- Queries frequently filter/join on specific columns.
- Micro-partition pruning is not effective (check `Partitions Scanned vs Total` in Query Profile).
- The table is large enough to benefit from clustering (> 1 TB is a common rule of thumb).
- The performance gain justifies the maintenance cost (Automatic Clustering uses credits).

```mermaid
graph TD
    A[Billion-row table] --> B{Queries filter on a column consistently?}
    B -->|No| NC[No clustering key needed\nSave credits]
    B -->|Yes| C{Is pruning already effective?}
    C -->|Yes - partitions scanned is low| NC
    C -->|No - full table scan every query| CK[Add CLUSTER BY that column]
    CK --> D{Table > ~1 TB?}
    D -->|No| E[Consider: gain may not justify cost]
    D -->|Yes| F[Cluster - significant benefit expected]
```

```sql
-- Check clustering effectiveness
SELECT SYSTEM$CLUSTERING_INFORMATION('orders', '(order_date)');

-- Add clustering key
ALTER TABLE orders CLUSTER BY (order_date, region);

-- Monitor automatic clustering usage
SELECT * FROM SNOWFLAKE.ACCOUNT_USAGE.AUTOMATIC_CLUSTERING_HISTORY
ORDER BY START_TIME DESC;
```

---

## Q38. Difference Between Result Cache and Warehouse Cache?

| | Result Cache | Warehouse Cache |
|---|---|---|
| **Stores** | Final query result set | Table data blocks (micro-partitions) in memory |
| **Location** | Cloud Services layer | Virtual Warehouse (SSD/memory) |
| **Re-execution needed?** | No — returns instantly | No — data served from memory, no S3 read |
| **Valid for** | 24 hours (if underlying data unchanged) | While the warehouse is running and not suspended |
| **Benefits subsequent queries?** | Any warehouse, any user (same SQL) | Only the same warehouse |
| **Specific to warehouse?** | No | Yes |

```mermaid
flowchart LR
    Q[Identical SQL query] --> RC{Result Cache\nCloud Services}
    RC -->|HIT - same SQL + data unchanged| R1[Return in <1s\nno warehouse needed]
    RC -->|MISS| WH[Virtual Warehouse]
    WH --> WC{Warehouse Cache\nIn-memory blocks}
    WC -->|HIT| R2[Return from memory\nno S3 read]
    WC -->|MISS| S3[Read from Storage\nS3/Azure/GCS]
```

---

## Q39. Your Query Performs a Large Join and Consumes Excessive Memory. What Would You Do?

```mermaid
flowchart TD
    P[Memory-heavy join] --> QP[1. Query Profile\nCheck: Spill to Local / Remote Storage]
    QP --> F[2. Filter aggressively BEFORE the join\nReduce row count entering join]
    F --> J[3. Verify join keys are correct\nNo accidental Cartesian product]
    J --> D[4. Check for unexpected row multiplication\nCOUNT before and after join]
    D --> U[5. Increase warehouse size\nif spilling persists]
    U --> O[6. Consider pre-aggregating\nbefore joining large tables]
```

```sql
-- Check for row multiplication (classic join bug)
SELECT COUNT(*) FROM orders;             -- e.g. 10M
SELECT COUNT(*) FROM order_items;        -- e.g. 50M
SELECT COUNT(*) FROM orders o
JOIN order_items i ON o.order_id = i.order_id;  -- should be ~50M, not 500M

-- Pre-aggregate to reduce join size
WITH order_totals AS (
  SELECT order_id, SUM(amount) AS total
  FROM order_items
  GROUP BY order_id               -- 10M rows, not 50M
)
SELECT o.customer_id, ot.total
FROM orders o
JOIN order_totals ot ON o.order_id = ot.order_id;
```

---

## Q40. Your Query is Slow Because of Duplicate Records in the Source Table. How Would You Optimize?

```sql
-- Step 1: Deduplicate before joining/aggregating
WITH deduped_source AS (
  SELECT *
  FROM source_table
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY id
    ORDER BY updated_at DESC
  ) = 1
)
SELECT ...
FROM deduped_source
JOIN other_table ...;

-- Step 2: If this is recurring, deduplicate at the Silver layer ingestion
-- (don't let duplicates propagate to downstream Gold tables)
```

---

![Page 9](img/snowflake_q41_45.png)

---

## Q41. How Would You Load a Large CSV File from AWS S3 into Snowflake?

```sql
-- Step 1: Storage Integration (one-time setup)
CREATE STORAGE INTEGRATION s3_int
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_ALLOWED_LOCATIONS = ('s3://your-bucket/');

-- Step 2: External Stage
CREATE STAGE s3_sales_stage
  URL = 's3://your-bucket/sales/'
  STORAGE_INTEGRATION = s3_int
  FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1);

-- Step 3: Load (Snowflake auto-splits large files into parallel streams)
COPY INTO sales
FROM @s3_sales_stage
FILE_FORMAT = (TYPE = 'CSV', SKIP_HEADER = 1)
ON_ERROR = 'CONTINUE';
```

**Performance tip:** Split large files into multiple smaller files (100–250 MB each) before loading. Snowflake parallelises across files — one 10 GB file is slower than 40 × 250 MB files.

---

## Q42. What is a Storage Integration in Snowflake?

**Answer:** Storage Integration provides a secure and managed way to access external storage (AWS S3, Azure Blob, GCS). It eliminates the need to store credentials directly in Snowflake. Used for secure data loading and unloading (COPY INTO / UNLOAD).

```mermaid
graph LR
    SF[Snowflake] -->|Storage Integration\nIAM Role / Service Account| S3[AWS S3\nAzure Blob\nGCS]
    SF -->|No credentials stored\nin stage or query| S3
    Admin[Cloud Admin] -->|Grant storage access\nto Snowflake IAM role| S3
```

**How it works:**
1. You create a `STORAGE INTEGRATION` in Snowflake — Snowflake generates a managed IAM entity.
2. You grant that IAM entity read (and optionally write) access to your cloud storage.
3. Stages reference the integration — no access keys ever appear in SQL.

---

## Q43. How Would You Share Data with Another Snowflake Account (Data Sharing)?

```sql
-- Provider side (your account)
CREATE SHARE sales_share;

GRANT USAGE ON DATABASE sales_db TO SHARE sales_share;
GRANT USAGE ON SCHEMA sales_db.public TO SHARE sales_share;
GRANT SELECT ON ALL TABLES IN SCHEMA sales_db.public TO SHARE sales_share;

-- Add the consumer account
ALTER SHARE sales_share ADD ACCOUNTS = <consumer_account_locator>;

-- Consumer side (their account) — read-only, no data movement
CREATE DATABASE shared_sales FROM SHARE <provider_account>.sales_share;
SELECT * FROM shared_sales.public.orders;
```

```mermaid
graph LR
    P[Provider Account\nSales Data] -->|Secure Data Share\nno copy of data| C[Consumer Account\nRead-only access]
    P -->|Live data\nupdates instantly| C
```

**Key benefit:** Data is never copied — the consumer queries the provider's storage in real time. Changes in the provider's tables are immediately visible to the consumer.

---

## Q44. How Would You Monitor a Long-Running or Expensive Query in Snowflake?

```sql
-- Query history with cost and runtime
SELECT
  query_id,
  user_name,
  warehouse_name,
  execution_time / 1000          AS execution_seconds,
  credits_used_cloud_services    AS credits_used,
  query_text
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY())
ORDER BY execution_time DESC
LIMIT 20;

-- Account-level history (requires ACCOUNTADMIN or MONITOR privilege)
SELECT *
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE start_time >= DATEADD('hour', -24, CURRENT_TIMESTAMP())
  AND execution_status = 'SUCCESS'
ORDER BY total_elapsed_time DESC
LIMIT 20;

-- Kill a running query
SELECT SYSTEM$CANCEL_QUERY('<query_id>');
```

**Monitoring workflow:**
1. Snowflake UI → **Activity → Query History** — visual filter by user, warehouse, duration.
2. Click any query → **Query Profile** — flame graph showing where time was spent.
3. Set up **Resource Monitors** to alert or suspend warehouses when credit limits are hit.

---

## Q45. How Would You Handle Data Quality Issues (Nulls, Duplicates, Invalid Values) During Data Loading?

```sql
-- Apply validations during load
COPY INTO clean_customers
FROM @stage/customer_file/
FILE_FORMAT = (TYPE = 'CSV')
ON_ERROR = 'CONTINUE';          -- Don't fail; capture rejections

-- Cleanse with SQL before final insert
INSERT INTO customers_silver
SELECT
  customer_id,
  TRIM(UPPER(COALESCE(customer_name, 'UNKNOWN')))  AS customer_name,
  REGEXP_REPLACE(phone, '[^0-9]', '')              AS phone,   -- strip non-numeric
  DISTINCT *                                                   -- remove duplicates
FROM customers_raw
WHERE customer_id IS NOT NULL;  -- reject rows without PK

-- Or use VALIDATION_MODE for a dry run first
COPY INTO clean_customers
FROM @stage/customer_file/
FILE_FORMAT = (TYPE = 'CSV')
VALIDATION_MODE = 'RETURN_ERRORS';
```

---

![Page 10](img/snowflake_q46_50.png)

---

## Q46. How Would You Implement a Data Retention Policy in Snowflake?

```sql
-- Set Time Travel retention at table level (Enterprise: up to 90 days)
ALTER TABLE orders SET DATA_RETENTION_TIME_IN_DAYS = 30;

-- Set at schema or database level
ALTER DATABASE prod_db SET DATA_RETENTION_TIME_IN_DAYS = 7;

-- Automated purge using a Task
CREATE TASK purge_old_orders
  WAREHOUSE = compute_wh
  SCHEDULE = 'USING CRON 0 2 * * * UTC'   -- daily at 2am UTC
AS
DELETE FROM orders
WHERE order_date < DATEADD('day', -30, CURRENT_DATE());

ALTER TASK purge_old_orders RESUME;
```

```mermaid
timeline
    title Data Retention Strategy
    section Active Data
        Days 0-30 : Queryable in current table
    section Time Travel
        Days 1-30 : Queryable with AT / BEFORE clause
    section Fail-safe
        Days 31-37 : Snowflake internal recovery only
    section Purged
        Day 38+ : Data gone - no recovery possible
```

---

## Q47. How Would You Recover Accidentally Deleted Data in Snowflake?

```sql
-- Option 1: Time Travel query to verify what was there
SELECT * FROM orders AT (TIMESTAMP => '2026-11-10 10:00:00'::TIMESTAMP);

-- Option 2: Restore into a recovery table
CREATE TABLE orders_recovered AS
SELECT * FROM orders AT (TIMESTAMP => '2026-11-10 10:00:00'::TIMESTAMP);

-- Option 3: UNDROP (table was dropped, not just rows deleted)
UNDROP TABLE orders;

-- Option 4: Atomic swap after recovery
CREATE TABLE orders_restored AS
SELECT * FROM orders AT (OFFSET => -7200);   -- 2 hours ago

ALTER TABLE orders_restored SWAP WITH orders; -- atomic rename swap
DROP TABLE orders_restored;                   -- clean up old version
```

**Decision tree:**

```mermaid
flowchart TD
    A[Data lost] --> B{What was deleted?}
    B -->|Rows deleted with DELETE| C[Time Travel + INSERT or CLONE]
    B -->|Table dropped| D[UNDROP TABLE]
    B -->|Schema dropped| E[UNDROP SCHEMA]
    B -->|Database dropped| F[UNDROP DATABASE]
    C --> G{Within retention period?}
    G -->|Yes| H[Recover via AT/BEFORE]
    G -->|No| I[Contact Snowflake support\nFail-safe window 7 days]
```

---

## Q48. Your Team Wants to Control Costs While Running Large Queries. What Would You Do?

```mermaid
graph TD
    C[Cost Control] --> W[Warehouse sizing\nScale up only when needed]
    C --> A[Auto-suspend + Auto-resume\nSuspend after 60s idle]
    C --> M[Monitor with ACCOUNT_USAGE\nand QUERY_HISTORY]
    C --> O[Optimise queries\nFilter early, cluster keys, result cache]
    C --> R[Resource Monitors\nAlert or suspend at credit limits]
```

```sql
-- Auto-suspend and auto-resume (critical for cost control)
ALTER WAREHOUSE compute_wh
  SET AUTO_SUSPEND = 60          -- suspend after 60 seconds idle
      AUTO_RESUME = TRUE;        -- resume automatically on query

-- Resource monitor to cap spend
CREATE RESOURCE MONITOR monthly_cap
  WITH CREDIT_QUOTA = 500        -- 500 credits per month
  TRIGGERS
    ON 80 PERCENT DO NOTIFY      -- alert at 80%
    ON 100 PERCENT DO SUSPEND;   -- suspend warehouse at 100%

ALTER WAREHOUSE compute_wh SET RESOURCE_MONITOR = monthly_cap;

-- Monitor warehouse usage
SELECT
  warehouse_name,
  SUM(credits_used) AS total_credits,
  SUM(credits_used) * 3          AS approx_cost_usd   -- $3/credit approx
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE start_time >= DATE_TRUNC('month', CURRENT_DATE())
GROUP BY 1
ORDER BY 2 DESC;
```

---

## Q49. How Would You Implement an Incremental Data Load in Snowflake?

**Two patterns:**

**Pattern A — Watermark column (updated_at):**
```sql
-- Load only rows newer than the last load
MERGE INTO target t
USING (
  SELECT * FROM source
  WHERE updated_at > (SELECT COALESCE(MAX(updated_at), '1900-01-01') FROM target)
) s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET t.amount = s.amount, t.updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT (id, amount, updated_at) VALUES (s.id, s.amount, s.updated_at);
```

**Pattern B — Streams + Tasks (CDC, no watermark needed):**
```sql
-- Stream captures changes automatically
MERGE INTO target t
USING (SELECT * FROM source_stream) s
ON t.id = s.id
WHEN MATCHED AND s.METADATA$ACTION = 'DELETE' THEN DELETE
WHEN MATCHED THEN UPDATE SET t.amount = s.amount
WHEN NOT MATCHED THEN INSERT (id, amount) VALUES (s.id, s.amount);
```

```mermaid
flowchart LR
    S[Source System] -->|New/changed rows only| INC[Incremental Extract\nWatermark OR Stream]
    INC --> MERGE[MERGE INTO target\nUpsert + Delete]
    MERGE --> T[Target Table\nAlways current]
```

---

## Q50. Best Practices for a Scalable and Cost-Effective Snowflake Solution

```mermaid
mindmap
  root((Snowflake\nBest Practices))
    Compute
      Right-size warehouse for workload
      Auto-suspend enabled on all warehouses
      Separate warehouses for ETL vs BI vs ML
    Storage
      Clustering keys for large frequently-filtered tables
      Partition pruning - avoid functions on filter columns
      Use COPY INTO with file splitting
    Data Loads
      Incremental loads - Streams + MERGE over full reloads
      Use Snowpipe for continuous ingestion
      Compression - use GZIP / ZSTD
    Cost Control
      Resource Monitors on all warehouses
      Monitor ACCOUNT_USAGE weekly
      Result Cache - identical SQL text reuse
    Data Quality
      Validate at ingest - VALIDATION_MODE
      Quarantine bad records
      NOT NULL and CHECK constraints
    Governance
      RBAC - role hierarchy, least privilege
      Column masking for PII
      Row-level security for multi-tenant
```

**Top 5 to remember for interviews:**

| Practice | Why it matters |
|---|---|
| Auto-suspend on all warehouses | Idle warehouses burn credits silently — biggest cost waste |
| Clustering keys on large tables | Enables micro-partition pruning — biggest query speed-up |
| Incremental loads over full reloads | Full reload of TBs daily = huge cost and time |
| COPY INTO with file splitting | Parallelism — 100 × 100 MB files >> 1 × 10 GB file |
| Resource Monitors | Hard stop on runaway spend — essential for production |

---

*Source: DataMasterClub — 50 Scenario-Based Snowflake Interview Questions & Answers*  
*Captured: 2026-12-27*
