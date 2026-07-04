# Snowflake — Complete Study Guide

## Overview

**Snowflake** is a fully-managed, cloud-native data platform delivered as SaaS. It began as a cloud data warehouse and has grown into a broader "Data Cloud" spanning warehousing, data lakes, data engineering (pipelines), data sharing, and ML/apps (Snowpark, Cortex, Streamlit).

**The problem it solves.** Legacy warehouses (Teradata, on-prem Oracle, even Redshift's early node model) tightly couple **storage and compute** on shared clusters. That forces painful trade-offs: adding storage means paying for compute you don't need; a heavy ETL job starves the BI dashboards sharing the same cluster; you resize by rebalancing data across nodes. Snowflake's core innovation is **decoupling storage from compute** while keeping a single logical copy of the data, so many independent compute clusters read the same tables concurrently without contention.

**Where it sits in a modern data platform.** Snowflake is the **cloud warehouse / lakehouse serving layer**. Upstream: ingestion via Fivetran/Airbyte/Snowpipe/Kafka connector, or raw files in S3/GCS/Azure Blob. Transformation: **dbt** or Snowpark run *inside* Snowflake (ELT — load raw, transform in-warehouse). Downstream: BI (Tableau, Power BI, Looker), reverse-ETL, ML feature stores, data apps. Orchestration by **Airflow / Dagster / dbt Cloud**, or native **Tasks**.

**When to use it.** Analytical (OLAP) workloads: dashboards, ad-hoc SQL, large aggregations, ELT, data sharing across orgs, semi-structured JSON at scale, near-real-time ingestion, ML on warehouse data. Its separation of compute makes it ideal for **mixed workloads with spiky demand** and multi-team environments.

**When to avoid it.** High-frequency single-row **OLTP** (use Postgres/DynamoDB); ultra-low-latency lookups (< 10 ms point reads); tiny always-on workloads where a serverless query engine or even DuckDB is cheaper; workloads needing full control of the runtime (Snowflake is closed SaaS — no cluster SSH). Its credit model can also get expensive if warehouses are left running or oversized.

---

## Core Concepts

| Concept | What it is |
|---|---|
| **Three-layer architecture** | Storage (S3/blob) · Compute (virtual warehouses) · Cloud Services (brain) — independently scaled |
| **Virtual Warehouse** | A named, resizable MPP compute cluster; the *only* thing that burns credits while running queries |
| **Micro-partition** | Immutable ~50–500 MB (compressed) columnar storage unit, auto-created; carries min/max/count metadata |
| **Pruning** | Skipping micro-partitions whose min/max can't match a `WHERE` predicate — the main perf lever |
| **Clustering key** | A declared column set that Snowflake keeps physically co-located for better pruning on huge tables |
| **Caching** | Result cache (24h), metadata cache, warehouse-local SSD cache — cut compute and latency |
| **Time Travel** | Query/restore data as of a past timestamp within the retention window (0–90 days) |
| **Fail-safe** | 7-day Snowflake-managed recovery window *after* Time Travel expires (Snowflake support only) |
| **Zero-copy clone** | Instant metadata-only copy of a table/schema/database; shares micro-partitions until changed |
| **VARIANT** | Native semi-structured column type storing JSON/Avro/Parquet/XML with columnar sub-storage |
| **RBAC** | Privileges granted to **roles**, roles granted to users/roles — never directly to users |
| **Secure Data Sharing** | Share live tables to other accounts with no data copy or movement |

**Editions** (feature/price tiers): Standard → Enterprise (multi-cluster warehouses, up to 90-day Time Travel, materialized views) → Business Critical (HIPAA/PCI, customer-managed keys, failover) → VPS (isolated).

---

## Architecture

Snowflake is a **shared-data, multi-cluster** architecture — hybrid of shared-disk (single copy of data) and shared-nothing (MPP compute over local caches).

```
                    ┌─────────────────────────────────────────────┐
                    │            CLOUD SERVICES LAYER               │
                    │  (the "brain" — stateless, multi-tenant)      │
                    │  • Authentication & RBAC                      │
                    │  • Query parsing, optimization, planning      │
                    │  • Metadata store (micro-partition min/max,   │
                    │    table/schema defs, statistics)             │
                    │  • Transaction mgmt (ACID), result cache      │
                    │  • Infrastructure mgmt, security              │
                    └───────────────┬───────────────────────────────┘
                                    │ (plans + metadata)
       ┌────────────────┬──────────┴──────────┬────────────────┐
       │                │                     │                │
 ┌───────────┐    ┌───────────┐         ┌───────────┐    ┌───────────┐
 │  VW: ETL  │    │  VW: BI   │         │ VW: DS/ML │    │ VW: adhoc │   COMPUTE LAYER
 │  (XL)     │    │  (M x3    │         │  (L)      │    │  (XS)     │   (virtual
 │           │    │  clusters)│         │           │    │           │    warehouses)
 └─────┬─────┘    └─────┬─────┘         └─────┬─────┘    └─────┬─────┘
       │ local SSD cache      │ local SSD cache     │ ...         │
       └────────────────┴──────────┬──────────┴────────────────┘
                                    │  (columnar reads/writes)
                    ┌───────────────┴───────────────────────────────┐
                    │           CENTRALIZED STORAGE LAYER            │
                    │   Cloud object store (S3 / GCS / Azure Blob)   │
                    │   Data in Snowflake's proprietary, compressed, │
                    │   columnar MICRO-PARTITIONS. One logical copy;  │
                    │   every warehouse reads the same data.          │
                    └────────────────────────────────────────────────┘
```

**How they interact:** A client sends SQL to **Cloud Services**, which authenticates, checks RBAC, parses and optimizes the query using **metadata** (including which micro-partitions can be pruned), then dispatches a plan to the target **virtual warehouse**. The warehouse's nodes read the needed micro-partitions from **storage** (or its local SSD cache), execute in parallel, and return results — which Cloud Services may also **cache**. Because storage is centralized, you can spin up a brand-new warehouse and immediately query existing tables with zero data movement.

---

## Hands-on / Code

**Virtual warehouse — create, size, auto-suspend/resume, multi-cluster:**
```sql
CREATE WAREHOUSE etl_wh
  WAREHOUSE_SIZE = 'XLARGE'      -- t-shirt sizing: XS,S,M,L,XL,2XL...6XL
  AUTO_SUSPEND   = 60            -- seconds idle before it suspends (stops billing)
  AUTO_RESUME    = TRUE          -- resume on next query
  INITIALLY_SUSPENDED = TRUE;

-- Multi-cluster for concurrency (Enterprise+): scale OUT under load
CREATE WAREHOUSE bi_wh
  WAREHOUSE_SIZE = 'MEDIUM'
  MIN_CLUSTER_COUNT = 1
  MAX_CLUSTER_COUNT = 5
  SCALING_POLICY = 'STANDARD';   -- or 'ECONOMY' (favor cost over latency)

ALTER WAREHOUSE etl_wh SET WAREHOUSE_SIZE = '2XLARGE';  -- resize instantly
```

**Loading data — stage + COPY INTO:**
```sql
CREATE OR REPLACE FILE FORMAT csv_ff TYPE=CSV FIELD_OPTIONALLY_ENCLOSED_BY='"' SKIP_HEADER=1;
CREATE OR REPLACE STAGE raw_stage
  URL='s3://my-bucket/orders/'
  STORAGE_INTEGRATION = my_s3_int
  FILE_FORMAT = csv_ff;

COPY INTO orders
  FROM @raw_stage
  ON_ERROR = 'CONTINUE'
  PURGE = FALSE;
```

**Semi-structured JSON with VARIANT:**
```sql
CREATE TABLE events (raw VARIANT);
COPY INTO events FROM @json_stage FILE_FORMAT=(TYPE=JSON);

-- Query nested fields; :path for keys, [] for arrays, :: for casting
SELECT raw:user.id::INT              AS user_id,
       raw:event::STRING            AS event_type,
       raw:props.amount::NUMBER(12,2) AS amount,
       f.value:sku::STRING          AS sku
FROM events,
     LATERAL FLATTEN(input => raw:items) f
WHERE raw:event::STRING = 'purchase';
```

**Clustering key on a large table:**
```sql
ALTER TABLE fact_sales CLUSTER BY (event_date, region);
SELECT SYSTEM$CLUSTERING_INFORMATION('fact_sales', '(event_date, region)');
```

**Time Travel & clone:**
```sql
-- Query the table as it was 1 hour ago
SELECT * FROM orders AT(OFFSET => -3600);
SELECT * FROM orders BEFORE(STATEMENT => '<query_id>');

-- Restore a dropped table
UNDROP TABLE orders;

-- Zero-copy clone an entire database instantly (dev from prod, no storage cost)
CREATE DATABASE dev_db CLONE prod_db;
CREATE TABLE orders_snap CLONE orders AT(TIMESTAMP => '2026-07-01 00:00:00'::TIMESTAMP);
```

**Snowpipe (auto-ingest) + Streams + Tasks (CDC pipeline):**
```sql
-- 1. Snowpipe: continuous micro-batch load triggered by cloud event notifications
CREATE PIPE order_pipe AUTO_INGEST=TRUE AS
  COPY INTO raw_orders FROM @raw_stage FILE_FORMAT=csv_ff;

-- 2. Stream: change-tracking (CDC) on a table — records INSERT/UPDATE/DELETE
CREATE STREAM raw_orders_stream ON TABLE raw_orders;

-- 3. Task: scheduled/triggered SQL that consumes the stream and MERGEs downstream
CREATE TASK merge_orders
  WAREHOUSE = etl_wh
  SCHEDULE  = '1 MINUTE'
  WHEN SYSTEM$STREAM_HAS_DATA('raw_orders_stream')  -- skip if no changes = no cost
AS
  MERGE INTO orders t
  USING raw_orders_stream s ON t.id = s.id
  WHEN MATCHED AND s.METADATA$ACTION='DELETE' THEN DELETE
  WHEN MATCHED THEN UPDATE SET t.amount = s.amount
  WHEN NOT MATCHED THEN INSERT (id, amount) VALUES (s.id, s.amount);

ALTER TASK merge_orders RESUME;   -- tasks are created suspended
```

**Snowpark (Python DataFrame API, runs server-side):**
```python
from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, sum as sum_

session = Session.builder.configs(conn).create()
df = (session.table("orders")
        .filter(col("status") == "paid")
        .group_by("region")
        .agg(sum_("amount").alias("revenue")))
df.write.mode("overwrite").save_as_table("revenue_by_region")  # pushed down to SQL
```

**RBAC:**
```sql
CREATE ROLE analyst;
GRANT USAGE ON WAREHOUSE bi_wh TO ROLE analyst;
GRANT USAGE ON DATABASE prod_db TO ROLE analyst;
GRANT USAGE ON SCHEMA prod_db.public TO ROLE analyst;
GRANT SELECT ON ALL TABLES IN SCHEMA prod_db.public TO ROLE analyst;
GRANT SELECT ON FUTURE TABLES IN SCHEMA prod_db.public TO ROLE analyst;  -- auto-grant new tables
GRANT ROLE analyst TO USER jdoe;
```

**Secure Data Sharing:**
```sql
CREATE SHARE sales_share;
GRANT USAGE ON DATABASE prod_db TO SHARE sales_share;
GRANT SELECT ON prod_db.public.revenue_by_region TO SHARE sales_share;
ALTER SHARE sales_share ADD ACCOUNTS = partner_acct;  -- consumer sees it live, no copy
```

---

## Q&A

### Basic

**Q: What is Snowflake and how is it different from a traditional data warehouse?**
A: Snowflake is a fully-managed cloud data platform delivered as SaaS. **Definition:** it's an OLAP warehouse where storage and compute are decoupled. **How it works:** a single logical copy of data lives in cloud object storage; many independent compute clusters (virtual warehouses) query it. **Apply:** unlike Teradata/on-prem where storage+compute are fixed together, you scale each independently and give each team its own warehouse — no resource contention, pay only for compute you run.

**Q: Name Snowflake's three architectural layers.**
A: **Storage** (compressed columnar micro-partitions in S3/GCS/Azure Blob), **Compute** (virtual warehouses — MPP clusters), and **Cloud Services** (the brain: auth, RBAC, query optimization, metadata, transactions, result cache). Each scales independently.

**Q: What is a virtual warehouse?**
A: A named, resizable MPP compute cluster. **How it works:** it's the only object that consumes credits while running; it reads micro-partitions from storage (or its local SSD cache) and executes queries in parallel. **Apply:** create separate warehouses per workload (ETL vs BI vs data science) so they never contend for resources; suspend when idle to stop billing.

**Q: What are auto-suspend and auto-resume?**
A: **Auto-suspend** stops a warehouse after N seconds of inactivity so it stops billing (billing is per-second, 60-second minimum on resume). **Auto-resume** restarts it automatically on the next query. Together they keep costs proportional to actual usage. A common pitfall: setting auto-suspend too aggressively (e.g., 5s) discards the warehouse-local cache repeatedly, hurting warm-query performance.

**Q: What is a micro-partition?**
A: Snowflake's automatic storage unit — an immutable, compressed, **columnar** file of ~50–500 MB (uncompressed) holding a contiguous set of rows. Snowflake creates them automatically as data lands; you never manage them. Each carries metadata (min/max/distinct/null counts per column) used for pruning.

**Q: What is the result cache?**
A: A Cloud-Services-layer cache of query **results**, kept for **24 hours**. If an identical query runs against unchanged data, Snowflake returns the cached result with **zero compute** (no warehouse needed, no credits). It's global across the account and independent of which warehouse ran the original.

### Intermediate

**Q: What is partition pruning and why does it matter?**
A: **Definition:** the optimizer uses each micro-partition's min/max metadata to skip partitions that can't satisfy a `WHERE` predicate. **How it works:** for `WHERE order_date = '2026-07-01'`, only partitions whose min/max date range includes that date are scanned. **Apply:** pruning is *the* main performance lever — filter on columns that correlate with data load order, or declare a clustering key so pruning stays effective as the table grows.

**Q: What is a clustering key and when do you add one?**
A: A declared set of columns Snowflake keeps physically co-located across micro-partitions to preserve pruning. **How it works:** Snowflake's automatic clustering service re-clusters in the background (costs credits). **Apply:** only for **large** tables (multi-TB, hundreds of GB+) where queries filter/join on a column that has drifted out of natural order. Choose low-to-moderate cardinality columns used in filters (e.g., `event_date`, `region`) — not high-cardinality unique IDs. Small tables don't need it.

**Q: Explain the three caches in Snowflake.**
A: (1) **Result cache** — 24h, Cloud Services, zero compute for identical queries on unchanged data. (2) **Metadata cache** — micro-partition min/max and stats used for pruning and instant `COUNT(*)`/`MIN`/`MAX` without scanning. (3) **Warehouse-local (SSD) cache** — each running warehouse caches raw micro-partition data on local SSD; warm queries avoid re-reading from object storage. Suspending a warehouse discards this cache.

**Q: Time Travel vs Fail-safe?**
A: **Time Travel** lets *you* query/restore/clone data as of a past point within a configurable retention window: 1 day (Standard) up to 90 days (Enterprise). Powers `AT/BEFORE`, `UNDROP`, and clone-from-past. **Fail-safe** is a further **7-day** window *after* Time Travel expires, recoverable **only by Snowflake support** for disaster recovery — you cannot query it and cannot disable it. Both increase storage cost.

**Q: What is zero-copy cloning?**
A: A **metadata-only** copy of a table/schema/database created instantly with `CLONE`. **How it works:** the clone points at the *same* underlying micro-partitions; no data is physically copied and it costs no extra storage until either the source or the clone is modified (copy-on-write). **Apply:** spin up a full-size dev/test/QA environment from prod in seconds at near-zero cost, or snapshot before a risky migration.

**Q: Snowpipe vs bulk COPY vs Snowpipe Streaming?**
A: **Bulk `COPY INTO`** uses a user warehouse for large scheduled batch loads. **Snowpipe** is serverless continuous micro-batch loading triggered by cloud event notifications (file arrives → auto-load), billed per-second serverless compute — good for files landing every few minutes. **Snowpipe Streaming** ingests **rows** directly via an SDK/Kafka connector with second-level latency and no staged files — for true streaming ingestion.

**Q: What are Streams and Tasks?**
A: A **Stream** is a change-tracking object (CDC) over a table/view — it records the INSERTs/UPDATEs/DELETEs since it was last consumed, exposing `METADATA$ACTION`/`METADATA$ISUPDATE`. A **Task** is scheduled or triggered SQL. Together they build in-warehouse pipelines: a Task runs on a schedule, checks `SYSTEM$STREAM_HAS_DATA` (so it skips — and costs nothing — when there are no changes), and MERGEs the stream's deltas downstream. Tasks can form DAGs via `AFTER`.

### Advanced

**Q: How does Snowflake achieve ACID transactions on immutable columnar files in object storage?**
A: Micro-partitions are immutable, so any DML writes **new** micro-partitions and the Cloud Services metadata layer atomically swaps which partitions constitute the table's current version. Because table versions are just metadata pointers over immutable files, Snowflake gets snapshot isolation, cheap Time Travel (old pointers retained for the retention window), and zero-copy clones (shared pointers) almost for free. Commit = metadata pointer flip; no in-place mutation.

**Q: A query on a huge table is slow despite a clustering key. How do you diagnose?**
A: Check `SYSTEM$CLUSTERING_INFORMATION` for **clustering depth** / overlap — high overlap means poor pruning. Inspect the **Query Profile**: look at "partitions scanned vs total" (bad pruning if near 100%), spilling to local/remote storage (undersized warehouse → resize UP), and exploding joins. Confirm the filter actually uses the clustering column and isn't wrapped in a function that defeats pruning. Consider scaling up (bigger warehouse) for a compute-bound scan vs scaling out (multi-cluster) for concurrency.

**Q: Scale UP vs scale OUT — when to use each?**
A: **Scale up** (bigger `WAREHOUSE_SIZE`) adds nodes/memory to a single cluster — use for a **single heavy query** that's slow or spilling (large sorts, big joins). Each size up roughly doubles compute and credits/hour. **Scale out** (multi-cluster, `MAX_CLUSTER_COUNT>1`) adds parallel clusters — use for **many concurrent users/queries** queuing (BI at peak). Snowflake auto-adds/removes clusters based on queue depth and scaling policy.

**Q: How does Snowflake's credit/cost model actually work?**
A: **Compute** is billed in **credits** = warehouse size × time running (per-second, 60s minimum), each size doubling the rate (XS=1, S=2, M=4, L=8, XL=16 credits/hr). A credit's dollar cost depends on edition and cloud/region. **Serverless** features (Snowpipe, Tasks that use serverless, automatic clustering, materialized-view maintenance, search optimization) bill separately. **Storage** is billed per-TB-month (compressed) including Time Travel + Fail-safe copies. **Cloud Services** is free up to 10% of daily compute. Biggest waste: oversized warehouses and no auto-suspend.

**Q: How do you optimize a workload that repeatedly filters on a high-cardinality point-lookup column?**
A: A clustering key suits range/low-cardinality filters, not point lookups on high-cardinality columns. Use the **Search Optimization Service** (`ALTER TABLE ... ADD SEARCH OPTIMIZATION`) which builds a persistent search-access-path structure to prune for equality/`IN` on high-cardinality columns and even semi-structured fields — trading serverless build/maintenance credits and extra storage for fast selective lookups.

**Q: What is a materialized view in Snowflake and its limitations?**
A: A precomputed, automatically-maintained result stored as its own micro-partitions (Enterprise+). Snowflake transparently rewrites eligible queries to use it and refreshes it in the background (serverless credits). Limitations: single-table only (no joins), limited aggregate/function support, and maintenance cost on high-churn base tables. For joins/complex logic, use **dynamic tables** (declarative, target-lag-based refresh) instead.

### Scenario-based

**Q: Your ETL job and the exec dashboard both hit Snowflake at 8 AM and everything crawls. Fix it.**
A: They're likely sharing one warehouse. Give each workload its **own** virtual warehouse — an `ETL_WH` (larger, scale-up for the heavy load) and a `BI_WH` (multi-cluster, scale-out for concurrent dashboard users). Because storage is shared, both read the same tables with **zero contention**. Set aggressive-but-sane `AUTO_SUSPEND` on the ETL warehouse and multi-cluster (min 1, max N) on BI so it scales out only during the morning peak.

**Q: A analyst accidentally ran `DELETE` without a `WHERE` on a 2 TB table. Recover it with minimal downtime.**
A: Use **Time Travel**. Immediately: `INSERT INTO tbl SELECT * FROM tbl BEFORE(STATEMENT => '<delete_query_id>')` after truncating, or clone the pre-delete state: `CREATE TABLE tbl_recovered CLONE tbl BEFORE(STATEMENT => '<id>')` then swap. No backups needed if within the retention window. If Time Travel already expired, it's in **Fail-safe** (7 days) — contact Snowflake support (slower, last resort). This is why retention should match your risk tolerance.

**Q: You need to give a partner company live access to one curated table without shipping them files nightly.**
A: Use **Secure Data Sharing**. Create a `SHARE`, grant `USAGE` on the database/schema and `SELECT` on the specific (ideally secure) view/table, then `ALTER SHARE ... ADD ACCOUNTS`. The consumer mounts it as a read-only database and always sees **live** data — no copying, no ETL, no storage on their side (they pay only their own compute to query it). For public distribution, publish a listing on the **Snowflake Marketplace**.

---

## Real-World Scenarios

### 1. Near-real-time CDC pipeline: Kafka → Snowpipe Streaming → Streams/Tasks → dbt marts
**Problem:** Order events flow through Kafka; the business wants dashboards no more than a couple minutes stale, with clean dimensional marts.
**Solution:** The **Snowflake Kafka connector (Snowpipe Streaming mode)** writes rows into a `raw_orders` landing table with second-level latency (no staged files). A **Stream** on `raw_orders` captures new rows; a **Task** (schedule `1 MINUTE`, gated on `SYSTEM$STREAM_HAS_DATA` so it costs nothing when idle) MERGEs deltas into a cleansed `stg_orders`. **dbt** (running in Snowflake, orchestrated by Airflow or dbt Cloud) builds star-schema marts on top. BI reads from a dedicated multi-cluster `BI_WH`.
**Stack:** Kafka, Snowpipe Streaming, Streams & Tasks, dbt, Airflow.

### 2. Instant, safe dev/test environments from production
**Problem:** Engineers need realistic full-scale data to test migrations, but copying multi-TB prod is slow and costs storage.
**Solution:** **Zero-copy clone** the whole prod database: `CREATE DATABASE dev CLONE prod;` — instant, no storage until modified. Each engineer clones their own sandbox, runs destructive tests, and drops it. CI pipelines clone-per-branch, run dbt tests against real data, and tear down. Combine with **Time Travel** clones to reproduce a bug against yesterday's exact data.
**Stack:** Snowflake cloning, Time Travel, dbt, CI/CD (GitHub Actions).

### 3. Semi-structured event analytics at scale
**Problem:** Product emits nested JSON events (varying schema); analysts want SQL over them without a rigid upfront schema and without a separate NoSQL store.
**Solution:** Land raw JSON into a `VARIANT` column via **Snowpipe** auto-ingest. Snowflake stores VARIANT in columnar sub-columns, so queries prune and scan efficiently. Analysts use `raw:path::type` and `LATERAL FLATTEN` to explode arrays; a scheduled **Task** projects hot fields into typed columns / a **dynamic table** for BI. Schema evolution is free — new JSON keys just appear.
**Stack:** Snowpipe, VARIANT/FLATTEN, Tasks / Dynamic Tables, Tableau.

### 4. ML feature engineering in-warehouse with Snowpark
**Problem:** A data science team wants to build features from warehouse data without exporting terabytes to a separate Spark cluster.
**Solution:** Use **Snowpark for Python**: DataFrame transformations are lazily compiled to SQL and **pushed down** to a Snowflake warehouse — data never leaves the platform. Register Python **UDFs/UDTFs** and stored procedures for custom logic; run training on Snowpark-optimized (memory-heavy) warehouses. Persist features to tables consumed by the model, all under the same RBAC and governance.
**Stack:** Snowpark (Python), Snowflake UDFs, virtual warehouses, RBAC.

---

## Cheat Sheet

**Three layers:** Storage (micro-partitions in blob) · Compute (virtual warehouses) · Cloud Services (brain: auth, optimize, metadata, cache).

**Warehouse sizing:** XS→6XL, each step ~2× credits/hr. **Scale UP** = bigger warehouse for one heavy query. **Scale OUT** = multi-cluster for concurrency. Always set `AUTO_SUSPEND` + `AUTO_RESUME`.

**Perf levers:** pruning (min/max metadata) > clustering key (huge tables, low-card filter cols) > search optimization (high-card point lookups) > materialized/dynamic tables. Check the **Query Profile** (partitions scanned, spilling).

**Caches:** result (24h, 0 credits) · metadata (instant COUNT/MIN/MAX, pruning) · warehouse SSD (warm reads, lost on suspend).

**Recovery:** Time Travel (0–90d, you) → Fail-safe (+7d, support only). `AT/BEFORE`, `UNDROP`, `CLONE ... BEFORE`.

**Cloning:** `CREATE ... CLONE` = instant, metadata-only, copy-on-write, near-zero cost.

**Ingestion:** `COPY INTO` (batch) · Snowpipe (serverless micro-batch, event-driven) · Snowpipe Streaming (rows, sub-minute).

**Pipelines:** Stream (CDC deltas) + Task (scheduled/triggered SQL, gate on `SYSTEM$STREAM_HAS_DATA`) → MERGE. Tasks form DAGs.

**JSON:** `VARIANT` column; `col:path.key::TYPE`; `LATERAL FLATTEN(input => col:arr)`.

**Snowpark:** Python/Java/Scala DataFrames compiled to SQL, pushed down — data stays in Snowflake.

**RBAC:** privileges → roles → users/roles. Never grant to users directly. Use `FUTURE` grants for new objects.

**Sharing:** `SHARE` → grant SELECT → `ADD ACCOUNTS`. Live, no copy. Marketplace for public listings.

**Cost model:** credits = size × runtime (per-sec, 60s min); serverless features billed separately; storage per-TB-mo (incl. Time Travel/Fail-safe). Cloud Services free ≤10% of compute.

**vs Redshift:** Redshift (esp. classic) couples storage+compute per node; Snowflake fully decouples, auto-manages, no vacuum/distkey tuning. RA3 + Serverless narrowed the gap but Snowflake needs less admin.

**vs BigQuery:** BigQuery is serverless (no warehouses to size; scan-based per-TB pricing by default). Snowflake gives you explicit, predictable compute (per-second credits) and fine-grained warehouse isolation. BigQuery shines for pure serverless/pay-per-query; Snowflake for controlled, multi-team compute and rich data sharing.
