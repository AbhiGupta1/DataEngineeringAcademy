# Delta Lake & the Lakehouse — Complete Study Guide

## Overview

**Delta Lake** is an open-source storage layer that brings **ACID transactions, schema enforcement/evolution, upserts (MERGE), and time travel** to **Parquet files sitting on object storage** (S3, ADLS, GCS). It is the technology that makes the **lakehouse** possible: warehouse-grade reliability at data-lake economics.

**The problem it solves.** Historically you ran two systems:

- A **data lake** — cheap object storage, open formats, any workload (SQL, ML, streaming) — but *no transactions*: partial writes on failure, no isolation between readers and writers, silent schema corruption, no upserts, no time travel, unreliable directory listings.
- A **data warehouse** — reliable, transactional, fast BI — but expensive, closed, and awkward for ML/streaming.

Teams copied data lake → warehouse with brittle ETL, doubling storage and cost and adding latency. Delta collapses the two: **one copy of data in open Parquet**, with warehouse features layered on via a **transaction log**.

**Where it sits in a modern platform.** Delta is the **storage / table layer**. Ingestion (Kafka, Auto Loader, Spark) writes into it; transformation engines (Spark, dbt) build layered tables; BI and SQL engines (Databricks SQL, Trino, DuckDB, Snowflake) read from it; a catalog (Unity Catalog) governs it.

**When to use it**
- You want warehouse reliability (ACID, upserts, time travel) directly on cheap storage.
- You have streaming + batch + ML on the same data and want one copy.
- You need CDC apply, SCD dimensions, GDPR deletes, or reproducible ML datasets.
- You're on Spark/Databricks or an engine that reads Delta.

**When to avoid / reconsider**
- Sub-millisecond OLTP point lookups/updates → use an operational database, not a lake format.
- Tiny single-node datasets where plain Parquet/DuckDB is simpler.
- A hard multi-engine-open mandate where the org standardizes on **Iceberg** (though Delta UniForm now bridges this).

---

## Core Concepts

| Concept | What it means |
|---|---|
| **Lakehouse** | Warehouse features on lake storage; one open copy of data, no lake→warehouse ETL. |
| **Delta table** | Parquet **data files** + a **transaction log** (`_delta_log`) that says which files form each version. |
| **Transaction log** | Ordered JSON commits (`0...0.json`, `0...1.json`, …) of *actions*; the table state = replay of all actions. |
| **Checkpoint** | Every 10 commits, a Parquet snapshot of full state so readers skip long replays. |
| **ACID** | Atomicity (single-file commit), Consistency (schema checks), Isolation (optimistic concurrency), Durability (object store). |
| **Time travel** | Query any past version/timestamp; `RESTORE` to roll back. |
| **MERGE** | Atomic upsert (UPDATE/INSERT/DELETE) — CDC apply, SCD-2, dedupe. |
| **Schema enforcement** | Reject writes that don't match the schema (schema-on-write). |
| **Schema evolution** | Deliberately add/change columns via `mergeSchema` / `overwriteSchema`. |
| **OPTIMIZE** | Bin-compact small files into ~1 GB files. |
| **Z-Order** | Multi-dimensional clustering of filter columns to boost data skipping. |
| **Liquid clustering** | Modern, incremental replacement for partitioning + Z-Order; keys are changeable. |
| **VACUUM** | Physically delete tombstoned files older than retention (default 7 days). |
| **CDF** | Change Data Feed — row-level insert/update/delete changes between versions. |

### Delta vs plain Parquet

| Capability | Parquet directory | Delta Lake |
|---|---|---|
| Atomic multi-file writes | ❌ (partial data on failure) | ✅ (one atomic commit) |
| Reader/writer isolation | ❌ | ✅ (snapshot isolation) |
| Schema enforcement | ❌ | ✅ |
| Upsert / delete (MERGE) | ❌ | ✅ |
| Time travel / rollback | ❌ | ✅ |
| Reliable file listing | ❌ (object-store LIST) | ✅ (log is source of truth) |
| Data skipping stats | limited | ✅ (min/max/null in log) |
| File format | Parquet | **still Parquet** |

### Delta vs Iceberg vs Hudi

| | **Delta Lake** | **Apache Iceberg** | **Apache Hudi** |
|---|---|---|---|
| Metadata design | Log-based (`_delta_log`) | Metadata tree (manifests) | Timeline + indexes |
| Sweet spot | Spark/Databricks, MERGE, streaming | Engine-neutral open standard | High-frequency upserts / ingest |
| Standout features | Liquid clustering, CDF, deletion vectors, UniForm | Hidden partitioning, partition **evolution** | Record-level index, COW/MOR control |
| Engine reach | Broad (via UniForm for Iceberg readers) | Very broad (Trino, Flink, Snowflake, BigQuery) | Spark/Flink-centric |
| Pick when | On Databricks / Spark-first | Multi-engine open lakehouse | Streaming upsert-heavy ingest |

---

## Architecture

A Delta table is a directory containing Parquet data files plus a `_delta_log/` folder:

```
my_table/
├── part-0000-....snappy.parquet        ← data (plain Parquet)
├── part-0001-....snappy.parquet
├── region=EU/part-....parquet          ← (optional Hive partitions)
└── _delta_log/
    ├── 00000000000000000000.json       ← commit 0 (add files, metaData, protocol)
    ├── 00000000000000000001.json       ← commit 1 (add/remove...)
    ├── ...
    ├── 00000000000000000010.checkpoint.parquet  ← state snapshot @ v10
    ├── 00000000000000000011.json
    └── _last_checkpoint                ← pointer to newest checkpoint
```

**Read path**
```
Reader → read _last_checkpoint → load newest checkpoint.parquet (state @ vN)
       → replay JSON commits vN+1..latest
       → compute live file set (adds − removes) + schema
       → use per-file min/max stats to SKIP files that can't match predicate
       → read only surviving Parquet files
```

**Write path (optimistic concurrency)**
```
Writer → read snapshot @ version N-1
       → stage new Parquet files
       → attempt atomic commit of N.json
            ├─ success → done
            └─ lost race → read winner's commit, check for conflict
                 ├─ no conflict → retry commit as N+1
                 └─ conflict   → raise ConcurrentModificationException
```

**Medallion architecture** (the canonical Delta pipeline shape):
```
Kafka / files ──▶ BRONZE (raw, append)
                     │ stream / batch clean + dedupe
                     ▼
                  SILVER (validated, conformed)   ──(CDF)──┐
                     │ aggregate                            │
                     ▼                                      ▼
                  GOLD (business marts)  ◀── incremental via Change Data Feed
```

---

## Hands-on / Code

**Create & write (PySpark)**
```python
(df.write
   .format("delta")
   .mode("overwrite")
   .partitionBy("event_date")          # or prefer CLUSTER BY liquid clustering
   .saveAsTable("sales"))

# path-based
df.write.format("delta").save("s3://bucket/sales")
```

**Create (SQL) with liquid clustering**
```sql
CREATE TABLE sales (
  id BIGINT, customer_id BIGINT, amount DECIMAL(12,2), event_date DATE
) USING delta
CLUSTER BY (customer_id, event_date);
```

**Read + time travel**
```sql
SELECT * FROM sales;
SELECT * FROM sales VERSION AS OF 42;
SELECT * FROM sales TIMESTAMP AS OF '2026-06-01 00:00:00';
DESCRIBE HISTORY sales;
RESTORE TABLE sales TO VERSION AS OF 41;
```

```python
spark.read.format("delta").option("versionAsOf", 42).table("sales")
spark.read.format("delta").option("timestampAsOf", "2026-06-01").load(path)
```

**MERGE / upsert (SQL)**
```sql
MERGE INTO customers t
USING updates s
ON t.id = s.id
WHEN MATCHED AND s.op = 'delete' THEN DELETE
WHEN MATCHED THEN UPDATE SET t.email = s.email, t.updated_at = s.ts
WHEN NOT MATCHED THEN INSERT (id, email, updated_at) VALUES (s.id, s.email, s.ts);
```

**MERGE (PySpark DeltaTable API)**
```python
from delta.tables import DeltaTable
tgt = DeltaTable.forName(spark, "customers")
(tgt.alias("t").merge(updates.alias("s"), "t.id = s.id")
   .whenMatchedDelete("s.op = 'delete'")
   .whenMatchedUpdateAll()
   .whenNotMatchedInsertAll()
   .execute())
```

**Schema evolution**
```python
(df.write.format("delta").mode("append")
   .option("mergeSchema", "true").saveAsTable("events"))
```

**OPTIMIZE + Z-Order, and VACUUM**
```sql
OPTIMIZE sales WHERE event_date = '2026-07-01' ZORDER BY (customer_id, product_id);
VACUUM sales RETAIN 168 HOURS DRY RUN;   -- preview
VACUUM sales;                            -- delete files older than 7 days
```

**Streaming source → sink**
```python
(spark.readStream.format("delta").table("bronze_events")
   .withWatermark("ts", "10 minutes")
   .dropDuplicates(["event_id"])
 .writeStream.format("delta")
   .option("checkpointLocation", "/chk/silver_events")
   .outputMode("append")
   .toTable("silver_events"))
```

**Change Data Feed**
```sql
ALTER TABLE customers SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
```
```python
(spark.read.format("delta")
   .option("readChangeFeed", "true")
   .option("startingVersion", 41)
   .table("customers"))   # rows carry _change_type, _commit_version, _commit_timestamp
```

**Streaming CDC apply with foreachBatch + MERGE**
```python
def upsert(batch_df, _):
    (DeltaTable.forName(spark, "dim_customer").alias("t")
       .merge(batch_df.alias("s"), "t.id = s.id")
       .whenMatchedDelete("s.op = 'd'")
       .whenMatchedUpdateAll()
       .whenNotMatchedInsertAll()
       .execute())

(cdc_stream.writeStream
   .foreachBatch(upsert)
   .option("checkpointLocation", "/chk/dim_customer")
   .start())
```

---

## Q&A

### Basic

**Q: What is Delta Lake in one sentence?**
An open-source storage layer adding ACID transactions, schema enforcement, upserts, and time travel to Parquet files on object storage — turning a data lake into a lakehouse.

**Q: What is a lakehouse and what problem does it solve?**
It puts warehouse features (transactions, schema, upserts, time travel) directly on cheap object-storage files in open formats. It removes the need to run both a lake and a warehouse and the brittle ETL that copies data between them.

**Q: Is Delta a new file format?**
No. Data stays in plain Parquet. Delta only adds the `_delta_log` transaction log tracking which Parquet files belong to each version. An engine ignoring the log just sees Parquet.

**Q: What is `_delta_log`?**
A folder of ordered JSON commit files plus periodic Parquet checkpoints. Each JSON records one atomic commit's *actions* (`add`, `remove`, `metaData`, `protocol`, `commitInfo`).

**Q: How do you query an old version?**
`VERSION AS OF n` or `TIMESTAMP AS OF '...'`; inspect with `DESCRIBE HISTORY`; roll back with `RESTORE`.

**Q: What is schema enforcement?**
Delta rejects writes whose columns/types don't match the table schema (schema-on-write), preventing the silent drift you get by dumping arbitrary Parquet into a directory.

### Intermediate

**Q: How does Delta give ACID on object storage that lacks transactions?**
Atomicity = commit a single JSON file claiming the next version (all-or-nothing). Isolation = optimistic concurrency (validate against snapshot, retry on conflict). Consistency = schema/constraint checks before commit. Durability = the object store. On S3 a LogStore/commit coordinator ensures only one writer wins each version number.

**Q: Why do checkpoints exist?**
Without them, opening a table means replaying every commit ever. Every 10 commits Delta materializes full state into a Parquet checkpoint; readers load it and replay only the few commits after — keeping read cost bounded.

**Q: How does MERGE work and when is it used?**
It matches a source to the target and applies UPDATE/INSERT/DELETE atomically. Used for CDC apply, SCD Type-2 dimensions, and dedupe. It rewrites only affected files (copy-on-write); deletion vectors enable cheaper merge-on-read.

**Q: How do you evolve a schema safely?**
Opt in per write: `mergeSchema=true` adds new columns, `overwriteSchema=true` replaces the schema. Column mapping enables rename/drop without rewriting data.

**Q: What's the small-files problem and the fix?**
Streaming/MERGE create many tiny Parquet files that slow reads via per-file overhead. Fix with `OPTIMIZE` (compaction); prevent with liquid clustering, optimizeWrite/autoCompact, and reasonable trigger intervals.

**Q: What is data skipping?**
The log stores per-file min/max/null stats; the engine reads only files whose stats can match the predicate and skips the rest. Z-Order/liquid clustering make skipping far more effective.

### Advanced

**Q: How does optimistic concurrency resolve two concurrent writers?**
Both read version N-1 and stage files. The store lets only one write commit N. The loser reads the winner's commit, checks whether the operations conflict (e.g., overlapping files under serializable isolation); if not, it commits as N+1, otherwise it raises a concurrency exception to retry.

**Q: What are deletion vectors / merge-on-read?**
Instead of rewriting a whole Parquet file to drop a few rows (copy-on-write), Delta writes a compact bitmap marking deleted/updated rows. Readers apply it to skip those rows (merge-on-read). A later OPTIMIZE physically purges them.

**Q: What is liquid clustering and why beat partitioning + Z-Order?**
`CLUSTER BY` maintains clustering incrementally with no fixed directory partitions — avoiding partition skew and small-file explosions — and its keys are **changeable later** without a full rewrite. Recommended default for new tables.

**Q: How does Change Data Feed work?**
With CDF enabled, Delta records row-level changes (insert / update_preimage / update_postimage / delete). Reading with `readChangeFeed` between two versions returns only changed rows with `_change_type` / `_commit_version`, so consumers apply deltas instead of re-scanning.

**Q: What's the protocol / reader-writer version?**
The `protocol` action declares minimum reader/writer versions a client must support. New features (deletion vectors, column mapping, CDF, liquid clustering) bump these or add table features so incompatible older clients can't corrupt the table.

**Q: Delta vs plain Parquet — concretely?**
Parquet directories lack atomic multi-file writes, reader/writer isolation, schema enforcement, upserts/deletes, time travel, and reliable listing. Delta adds all via the log while keeping the Parquet open.

### Scenario-based

**Q: 50,000 tiny files are slowing dashboards. What do you do?**
`OPTIMIZE` recent partitions to ~1 GB files, add `ZORDER BY (filter_cols)`, schedule OPTIMIZE regularly, adopt liquid clustering + optimizeWrite on the writer, then VACUUM to reclaim space.

**Q: A bad backfill overwrote a Gold table 20 minutes ago. Recover?**
Find the last good version with `DESCRIBE HISTORY`, verify via `VERSION AS OF`, then `RESTORE TABLE ... TO VERSION AS OF n` — instant atomic rollback since old files still exist (unless VACUUMed).

**Q: You must keep a Silver dimension in sync from a Debezium CDC stream. Design?**
Land CDC into Bronze (append). Per micro-batch, dedupe to the latest change per key and `MERGE` into Silver (delete/update/insert). Run the MERGE inside `foreachBatch`; enable CDF on Silver so Gold consumes only changes.

**Q: A data scientist needs a reproducible training set months later. How?**
Pin the query to a specific Delta version/timestamp and store that version with the model. Anyone reruns `VERSION AS OF n` for byte-identical data. Keep VACUUM retention long enough to preserve those files.

---

## Real-World Scenarios

### 1) Kafka → Delta medallion lakehouse
**Problem.** Clickstream at 80k events/sec must become reliable, deduplicated, queryable tables for BI and ML — without a separate warehouse, and pipelines must be restartable exactly-once.
**Solution.** Stream Kafka → **Bronze** Delta (raw append, schema-enforced). A second Structured Streaming job reads Bronze as a Delta source, applies watermark + `dropDuplicates`, writes **Silver** with a checkpoint (exactly-once). **Gold** aggregates are built incrementally from Silver's **Change Data Feed**. Schedule OPTIMIZE + ZORDER on hot columns; VACUUM for housekeeping. The same open Parquet is also readable by Trino/DuckDB.
**Stack:** Kafka · Spark Structured Streaming · Delta Lake · Databricks SQL · Trino

### 2) dbt + Airflow batch lakehouse
**Problem.** Analysts want dbt SQL transforms with tests and lineage, but on lake economics with time travel and safe schema changes — not an always-on warehouse.
**Solution.** Airflow runs a daily DAG: ingestion lands extracts into **Bronze** Delta; **dbt** (Spark/Databricks adapter) materializes **Silver/Gold** Delta models with not-null/unique tests before publishing. `mergeSchema` absorbs new source columns without breaking runs. Each run creates a new Delta version → failed deploys undone with `RESTORE`, changes audited via `DESCRIBE HISTORY`. Weekly VACUUM.
**Stack:** Airflow · dbt · Spark · Delta Lake · S3/ADLS

### 3) SCD Type-2 dimension from CDC
**Problem.** A `customers` dimension must track history: on attribute change, close the old row and open a new current row, applied from a Debezium feed, correct under concurrent loads.
**Solution.** Consume CDC into staging Delta. Per micro-batch, `MERGE` into the SCD-2 dim: on matched change, UPDATE current row (`is_current=false`, `end_ts`), then INSERT the new version (`is_current=true`). Atomic MERGE + optimistic concurrency prevents partial application; time travel reconstructs the dim as of any load; CDF feeds downstream marts.
**Stack:** Debezium · Kafka · Spark · Delta Lake (MERGE + CDF)

### 4) Multi-engine open lakehouse with UniForm
**Problem.** Engineering standardizes on Databricks/Delta, but the org queries with Snowflake, BigQuery, and Trino that prefer **Iceberg** — and duplicating petabytes is unacceptable.
**Solution.** Write Delta tables with **UniForm** enabled so Delta emits Iceberg-compatible metadata beside its own log — one physical Parquet copy, two metadata views. Spark/Databricks write & MERGE via Delta; external engines read via the Iceberg REST catalog. Unity Catalog holds governance and lineage. Engine neutrality with no ETL copy or format migration.
**Stack:** Delta Lake (UniForm) · Apache Iceberg · Snowflake · Trino · Unity Catalog

---

## Cheat Sheet

**Mental model:** *Delta table = Parquet data files + `_delta_log` (ordered JSON commits + checkpoints). Current state = replay of add/remove actions.*

**Reads**
```sql
SELECT * FROM t VERSION AS OF 42;
SELECT * FROM t TIMESTAMP AS OF '2026-06-01';
DESCRIBE HISTORY t;
RESTORE TABLE t TO VERSION AS OF 41;
```

**Writes**
```python
df.write.format("delta").mode("append").option("mergeSchema","true").saveAsTable("t")
```

**Upsert**
```sql
MERGE INTO t USING s ON t.id=s.id
WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
```

**Maintenance**
```sql
OPTIMIZE t ZORDER BY (col);      -- compact + cluster
VACUUM t RETAIN 168 HOURS;       -- reclaim (7-day default; don't go lower)
```

**Liquid clustering** (prefer over partitioning + Z-Order)
```sql
CREATE TABLE t (...) USING delta CLUSTER BY (a, b);
ALTER TABLE t CLUSTER BY (a);    -- change keys anytime
```

**Change Data Feed**
```sql
ALTER TABLE t SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
-- read: .option("readChangeFeed","true").option("startingVersion", n)
```

**Streaming:** Delta is a first-class source (tails commits, exactly-once via checkpoint) and sink (atomic append).

**Defaults to remember:** checkpoint every **10** commits · VACUUM retention **7 days** · OPTIMIZE target ~**1 GB** files · MERGE = copy-on-write (deletion vectors = merge-on-read).

**Rules of thumb**
- Never VACUUM below 7 days — it breaks time travel and can corrupt live readers.
- Z-Order works best on 1–4 high-cardinality **filter** columns; else use liquid clustering.
- Enforce schema by default; evolve with `mergeSchema` deliberately.
- One MERGE per micro-batch via `foreachBatch` for streaming CDC.
- Delta on Databricks/Spark · Iceberg for engine-neutral open · Hudi for upsert-heavy ingest (or Delta **UniForm** to bridge).
