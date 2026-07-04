# Apache Iceberg — Complete Study Guide

## Overview

**Apache Iceberg is an open table format** — a specification plus a metadata layer that turns a collection of **Parquet / ORC / Avro** files sitting on object storage (S3, ADLS, GCS, HDFS) into a real **table with ACID transactions, full schema and partition evolution, snapshot isolation, and time travel**.

It is important to be precise about what Iceberg is *not*:

- It is **not a file format** — the rows live in Parquet/ORC/Avro underneath.
- It is **not storage** — that's your object store.
- It is **not a query engine** — Spark, Flink, Trino, Dremio, Snowflake, etc. do the compute.

Iceberg sits *between* the files and the engines. Because it's an open spec, **many engines read and write the same table**, so one physical copy of data serves the whole platform.

### The problem it solves

Iceberg was created at **Netflix (2017)** to fix the correctness and scale failures of **Hive tables**. A Hive table tracks its data **by directory**: a partition is a folder, and to plan a query the engine does a directory `LIST`. This breaks badly at scale:

- **No atomic commits** — readers can see half-written data.
- **Slow, expensive `LIST`** on object stores with millions of objects.
- **Unsafe schema changes** — dropping a middle column can silently shift every value.
- **Leaky partitioning** — every query must filter the physical partition column or full-scan.
- **Non-atomic writes** — object stores have no atomic directory rename.

Iceberg replaces directory listing with an **explicit metadata tree** that names every data file with statistics. Planning becomes a small metadata read (no `LIST`), commits are atomic (compare-and-swap), and schema/partition changes are safe metadata operations.

### Where it sits in a modern data platform

Iceberg is the **table layer of the open lakehouse**:

```
Engines:    Spark   Flink   Trino   Dremio   Snowflake   DuckDB
                \      |       |       |         |         /
Table format:            >>>  APACHE ICEBERG  <<<
                (metadata tree + REST/Glue/Nessie catalog)
                                  |
File format:          Parquet / ORC / Avro data files
                                  |
Storage:              S3 / ADLS / GCS / HDFS (object store)
```

### When to use / when to avoid

**Use Iceberg when:**
- You want an **open, multi-engine lakehouse** free of vendor lock-in.
- You need **ACID** correctness, `UPDATE`/`DELETE`/`MERGE`, and **time travel** on the lake.
- Your schema or partitioning **will change over time** (it always does).
- You have large tables where Hive-style `LIST`-based planning is too slow/costly.

**Avoid / reconsider when:**
- Tiny datasets where a single Parquet file or a warehouse table is simpler.
- Pure append-only telemetry with no updates, no evolution, and one engine — the overhead may not pay off.
- You are fully committed to Databricks and never leaving — **Delta Lake** is more native there (though UniForm now bridges to Iceberg).

---

## Core Concepts

| Concept | What it means |
|---|---|
| **Open table format** | Spec + metadata that makes files behave as an ACID table any engine can read. |
| **Metadata tree** | catalog → metadata.json → manifest list → manifest files → data files. |
| **Snapshot** | Immutable complete view of the table at a point in time (id + timestamp). |
| **Atomic commit** | Compare-and-swap on the catalog metadata pointer → snapshot isolation. |
| **Time travel** | Query the table `AS OF` a past snapshot/timestamp; one-command rollback. |
| **Hidden partitioning** | Declare a transform on a real column; Iceberg stores + prunes partitions automatically. |
| **Partition evolution** | Change the partition spec **without rewriting** existing data. |
| **Schema evolution** | Id-based, so add/drop/rename/reorder/widen are safe metadata edits. |
| **CoW / MoR** | Copy-on-Write (rewrite files) vs Merge-on-Read (delete files merged at read). |
| **Catalog** | Maps table name → current metadata pointer; provides atomic commits. |

### Snapshot isolation

Every write creates a new **snapshot**. Commits work by **optimistic concurrency**: a writer stages new files, then does a single **compare-and-swap (CAS)** on the catalog pointer. If another writer won the race, the CAS fails and the writer **retries** against the latest snapshot. Readers always pin a consistent snapshot and are **never blocked** by writers.

### Copy-on-Write vs Merge-on-Read

| | Copy-on-Write (CoW) | Merge-on-Read (MoR) |
|---|---|---|
| On change | Rewrite the whole affected data file | Write small **delete files**, merge at read |
| Write cost | High | Low |
| Read cost | Low (clean) | Higher until compaction |
| Best for | Read-heavy, batch updates | Streaming / CDC / frequent upserts |
| Set via | `write.*.mode = copy-on-write` | `write.*.mode = merge-on-read` |

MoR delete files come in two kinds: **positional** (mark rows by file + row position) and **equality** (mark rows matching column values). Both are merged out at read time until `rewrite_data_files` compacts them away.

### Iceberg vs Delta vs Hudi

| Dimension | **Iceberg** | **Delta Lake** | **Hudi** |
|---|---|---|---|
| Origin | Netflix | Databricks | Uber |
| Metadata model | Manifest tree | JSON txn log + checkpoints | Timeline + record index |
| Hidden partitioning | Yes | No | Partial |
| Partition evolution | Yes | Limited | Limited |
| Schema evolution | Id-based, strongest | Name-based, good | Good |
| CoW / MoR | Both | Both | Both |
| Engine neutrality | Highest | Spark-centric | Spark/Flink-centric |
| Catalogs | REST / Glue / Nessie / HMS / JDBC | Mostly Unity | HMS / others |
| Sweet spot | Open multi-engine lakehouse | Databricks ecosystem | Streaming upserts / CDC |

---

## Architecture

### The metadata tree

```
                 ┌──────────────┐
                 │   CATALOG    │   name -> current metadata.json  (atomic CAS here)
                 └──────┬───────┘
                        v
                 ┌──────────────┐
                 │ metadata.json│   schema(s), partition spec(s), sort orders,
                 │              │   table props, list of ALL snapshots
                 └──────┬───────┘
                        v
                 ┌──────────────┐
                 │ MANIFEST LIST│   one per snapshot (Avro): the manifests in it,
                 │ (per snapshot)│  each with partition ranges + counts
                 └──────┬───────┘
              ┌─────────┴─────────┐
              v                   v
     ┌────────────────┐  ┌────────────────┐
     │ MANIFEST FILE  │  │ MANIFEST FILE  │  (Avro) list data files with
     │  + col stats   │  │  + col stats   │  min/max, null counts, partition data
     └───────┬────────┘  └───────┬────────┘
             v                   v
       data files           data files       (Parquet / ORC / Avro rows)
```

**How a read plans:** the engine reads the catalog pointer → `metadata.json` (current snapshot) → its **manifest list** → prunes manifests by partition range → reads surviving **manifest files** → prunes **data files** by column min/max stats → scans only what survives. This is a few KB of metadata reads instead of millions of `LIST`/`HEAD` calls.

**How a write commits:** stage new data files → write new manifest files → write a new manifest list → write a new `metadata.json` (adds the new snapshot) → **CAS the catalog pointer**. On conflict, retry.

### Catalogs

The catalog is the main **integration decision**:

| Catalog | Notes |
|---|---|
| **REST** | Open HTTP spec; modern default, engine-agnostic, decouples clients from store. Implemented by Polaris, Unity, Lakekeeper, Gravitino. |
| **AWS Glue** | Serverless, native to EMR / Athena / AWS. |
| **Nessie** | Git-like: branches, tags, merges for data. |
| **Hive Metastore (HMS)** | Legacy but ubiquitous; eases Hive migration. |
| **JDBC** | Pointer in Postgres/MySQL; simple, no extra service. |
| **Hadoop** | Pointer in a file; fine for tests, **unsafe on S3** (no atomic rename). |

### Engines

| Engine | Role |
|---|---|
| **Spark** | Richest: full DDL/DML, `MERGE`, all maintenance procedures, streaming. |
| **Flink** | First-class streaming sink/source for CDC and real-time ingestion. |
| **Trino / Presto** | Fast interactive SQL and federated analytics. |
| **Dremio** | Lakehouse engine with Iceberg-native DML and optimization. |
| **Snowflake / Databricks / Athena / BigQuery / DuckDB / StarRocks** | Read (increasingly write) the same tables. |

### Table maintenance

Streaming and frequent writes create **small files** and (in MoR) accumulating **delete files**. Iceberg ships procedures to keep tables healthy:

- **`rewrite_data_files`** — compact small files (bin-pack) or sort/z-order for clustering.
- **`rewrite_manifests`** — compact metadata so planning stays fast.
- **`expire_snapshots`** — drop old snapshots and their unreferenced data files.
- **`remove_orphan_files`** — delete files no snapshot references (from failed jobs).

---

## Hands-on / Code

### Configure a Spark session with a REST catalog

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.prod", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.prod.type", "rest")
    .config("spark.sql.catalog.prod.uri", "https://polaris.company.com/api/catalog")
    .config("spark.sql.catalog.prod.warehouse", "s3://lake/warehouse")
    .getOrCreate())
```

### Create a table with hidden partitioning

```sql
CREATE TABLE prod.db.events (
  id      bigint,
  ts      timestamp,
  country string,
  payload string)
USING iceberg
PARTITIONED BY (days(ts), bucket(16, id))
TBLPROPERTIES ('write.target-file-size-bytes'='536870912');

-- queries need NO partition column; pruning is automatic
SELECT * FROM prod.db.events WHERE ts >= '2026-07-01' AND country = 'US';
```

### Schema evolution (metadata-only, safe)

```sql
ALTER TABLE prod.db.events ADD COLUMN region string AFTER country;
ALTER TABLE prod.db.events RENAME COLUMN payload TO body;
ALTER TABLE prod.db.events ALTER COLUMN id TYPE bigint;   -- safe widening
ALTER TABLE prod.db.events DROP COLUMN legacy_flag;
```

### Partition evolution (no data rewrite)

```sql
-- was daily; move to hourly going forward
ALTER TABLE prod.db.events DROP PARTITION FIELD days(ts);
ALTER TABLE prod.db.events ADD  PARTITION FIELD hours(ts);
```

### Row-level DML and MoR configuration

```sql
ALTER TABLE prod.db.orders SET TBLPROPERTIES (
  'write.update.mode'='merge-on-read',
  'write.delete.mode'='merge-on-read',
  'write.merge.mode' ='merge-on-read');

MERGE INTO prod.db.orders t
USING staged s ON t.id = s.id
WHEN MATCHED AND s.deleted THEN DELETE
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

### Time travel and rollback

```sql
-- inspect history
SELECT snapshot_id, committed_at, operation FROM prod.db.orders.snapshots
ORDER BY committed_at DESC;

-- read the past
SELECT * FROM prod.db.orders TIMESTAMP AS OF '2026-06-01 00:00:00';
SELECT * FROM prod.db.orders VERSION AS OF 3821550127947089009;

-- undo a bad load atomically
CALL prod.system.rollback_to_snapshot('db.orders', 3821550127947089009);
```

### Maintenance procedures

```sql
-- compact + sort for pruning
CALL prod.system.rewrite_data_files(
  table => 'db.events',
  strategy => 'sort', sort_order => 'ts',
  options => map('target-file-size-bytes','536870912','min-input-files','5'));

CALL prod.system.rewrite_manifests('db.events');
CALL prod.system.expire_snapshots('db.events', TIMESTAMP '2026-06-27 00:00:00');
CALL prod.system.remove_orphan_files(table => 'db.events',
  older_than => TIMESTAMP '2026-07-01 00:00:00');
```

### Inspect metadata tables

```sql
SELECT * FROM prod.db.events.files;        -- every data file + stats
SELECT * FROM prod.db.events.manifests;    -- manifest files
SELECT * FROM prod.db.events.history;      -- snapshot lineage
SELECT * FROM prod.db.events.partitions;   -- partition-level summary
```

---

## Q&A

### Basic

**Q: What is Apache Iceberg and what is it not?**
It's an **open table format** — a spec plus metadata layer that makes files on object storage behave as an ACID table with schema evolution, hidden partitioning, and time travel. It is **not** a file format (Parquet/ORC/Avro do that), **not** storage (S3/ADLS/GCS/HDFS), and **not** a query engine (Spark/Trino/Flink).

**Q: Name the levels of the Iceberg metadata tree in order.**
Catalog → `metadata.json` → manifest list (one per snapshot) → manifest files → data files.

**Q: What is a snapshot?**
An immutable, complete logical view of the table at a point in time, identified by a snapshot-id and timestamp. Every write produces one; the "current" snapshot is whatever the catalog pointer references.

**Q: What is time travel and how do you use it?**
Reading the table as it existed at a past snapshot, since old snapshots persist until expired. In Spark SQL: `TIMESTAMP AS OF '...'` or `VERSION AS OF <snapshot-id>`. Great for audits, debugging, and reproducible reads.

**Q: What is a catalog?**
The component mapping a table name to its current metadata pointer and providing atomic commits. Options: REST, AWS Glue, Nessie, Hive Metastore, JDBC, Hadoop.

### Intermediate

**Q: How does Iceberg guarantee ACID with concurrent writers?**
Optimistic concurrency: each writer stages new files, then does a single atomic **compare-and-swap** on the catalog metadata pointer. If someone committed first, the CAS fails and the writer retries against the new snapshot. Readers pin a consistent snapshot and are never blocked → snapshot isolation.

**Q: Explain hidden partitioning and why it beats Hive.**
You declare a **transform** on a real column (`days(ts)`, `bucket(16, id)`). Iceberg computes and stores the partition value per file, so queries filter the real column and pruning is automatic. Hive needs a physical partition column that every query must filter — forget it and you full-scan. Hidden partitioning removes that footgun and lets the physical layout change without touching queries.

**Q: How does partition evolution work without rewriting data?**
The partition spec is versioned in metadata and each data file records its spec-id. When you change the spec, existing files keep the old spec and new writes use the new one; the planner applies the correct spec per file, combining both in one query. No historical rewrite required.

**Q: Why is id-based schema tracking important?**
Reads resolve columns by a stable **field-id**, not by name or ordinal. So rename/reorder/add/drop/widen are metadata-only and can never read the wrong column or resurrect dropped data. Position-based formats can silently shift values when a middle column is dropped.

**Q: Compare Copy-on-Write and Merge-on-Read.**
CoW rewrites entire affected files → clean fast reads, expensive writes; best for read-heavy batch tables. MoR writes small delete files merged at read time → cheap writes, slower reads until compaction; best for streaming/CDC upserts. Set per operation via `write.update.mode` / `write.delete.mode` / `write.merge.mode`.

**Q: Why prefer a REST catalog?**
It's an open, engine-agnostic HTTP spec that decouples clients from the physical metadata store and centralizes atomic commits and access control. The Hadoop catalog needs atomic renames (unsafe on S3); HMS is legacy Thrift. Polaris, Unity, Lakekeeper, Gravitino implement REST.

### Advanced

**Q: Walk through a MERGE in merge-on-read mode.**
The engine reads matching data files; for changed/removed rows it writes **delete files** (positional referencing file+row, or equality on key columns) plus new data files for inserts/updates. A new snapshot references the new data and delete files. Reads apply deletes on the fly, so results are correct immediately. Read latency and delete-file count grow until `rewrite_data_files` compacts and removes them.

**Q: How do you design snapshot expiration and orphan cleanup safely?**
Keep enough history for your rollback/audit SLA (e.g. 7 days), then run `expire_snapshots` at that threshold. Run `remove_orphan_files` with a conservative `older_than` window (e.g. 3 days) so in-flight writes aren't deleted, after expiration, never over a location shared by multiple tables. Orchestrate as idempotent Airflow tasks with failure alerting.

**Q: What causes commit conflicts and how are they resolved?**
Two writers targeting the same snapshot both attempt CAS; the loser retries. On conflict Iceberg re-reads the latest snapshot and, if the operations don't logically conflict (e.g. appends to different partitions), replays and re-commits. Conflicting row-level changes may fail and require an application retry. Fewer, larger, partition-scoped commits reduce contention.

**Q: How do you tune file sizing and clustering?**
Target ~128MB–1GB files via `write.target-file-size-bytes` and periodic `rewrite_data_files` (bin-pack). For selective queries, **sort** or **z-order** on common filter columns so min/max stats prune tightly. Use `bucket(N, key)` on high-cardinality keys to bound file counts and speed key joins/dedup.

**Q: Compare Iceberg, Delta and Hudi as a senior engineer.**
Iceberg: vendor-neutral, manifest-tree metadata, best hidden partitioning + partition/schema evolution, widest catalog/engine support — the convergence standard. Delta: JSON+checkpoint log, superb in Databricks/Spark, UniForm now emits Iceberg metadata for interop. Hudi: record-index + timeline, optimized for fast streaming upserts and incremental (CDC) reads. Pick Iceberg for openness/multi-engine, Delta if all-in on Databricks, Hudi for heavy streaming-upsert workloads.

### Scenario-based

**Q: A nightly Spark load occasionally publishes corrupt rows and dashboards break before anyone notices. Make recovery instant.**
Every load is an atomic snapshot, so you roll back instead of restoring backups. Run a data-quality check on the new snapshot in Airflow; if it fails, `rollback_to_snapshot` to the last-good id (atomic pointer swap). Keep a 7-day expiration window so recent snapshots are available, and gate publication behind the DQ check so bad snapshots never become current.

**Q: Flink is streaming CDC into Iceberg and Trino reads are getting slow. Why, and the fix?**
Streaming CDC in MoR mode produces many small data and delete files, so Trino must merge deletes and open thousands of files. Fix: schedule `rewrite_data_files` (bin-pack + sort on the query key) to compact and apply deletes, `rewrite_manifests` to keep planning fast, and `expire_snapshots` to bound history. If reads dominate, consider CoW for updates. Orchestrate as an Airflow DAG on a short interval.

**Q: Spark for ETL, Trino for BI, Snowflake for finance — all on the same S3 data. How does Iceberg avoid three copies?**
Store the data once as Iceberg tables behind a shared REST catalog. Spark writes and maintains, Trino queries for BI, Snowflake reads as Iceberg tables. All engines resolve the same metadata tree and see consistent snapshots — one source of truth, no per-engine copy, no lock-in.

---

## Real-World Scenarios

### 1. Multi-engine open lakehouse on S3

**Problem:** Spark (ETL), Trino (BI), and Snowflake (finance) each keep their own copy of the data in different formats — triple storage cost, divergent logic, endless reconciliation.

**Solution:** Land data once as Iceberg tables on S3 behind a shared **REST catalog** (Polaris/Unity/Lakekeeper). Spark handles ingestion, DML, and maintenance; Trino queries the same tables with fast pruning; Snowflake reads them as native Iceberg tables. All engines see consistent snapshots via the shared metadata tree — one source of truth, zero copies, swappable vendors.

**Stack:** Iceberg · Spark · Trino · Snowflake · S3 · REST Catalog (Polaris)

### 2. Real-time CDC lakehouse with Flink

**Problem:** Operational Postgres changes must reach the lake within seconds, but naive streaming writes create millions of tiny files that cripple queries.

**Solution:** Debezium captures CDC to Kafka; Flink upserts into an Iceberg table in **merge-on-read** mode for low write latency. An Airflow DAG runs `rewrite_data_files` (sort on PK) + `rewrite_manifests` every 15 minutes to compact and apply deletes, plus nightly `expire_snapshots`. Trino serves dashboards. Freshness and read speed coexist because ingestion and compaction are decoupled.

**Stack:** Iceberg · Debezium · Kafka · Flink · Airflow · Trino

### 3. Safe schema & partition evolution on a growing table

**Problem:** A two-year-old events table is partitioned by day, hourly volume has exploded, and a new nullable column is needed — no multi-hour rewrite, no query downtime allowed.

**Solution:** Add the column with `ALTER TABLE ADD COLUMN` (id-based, metadata-only, instant; old rows read null). Evolve partitioning: `DROP PARTITION FIELD days(ts)` then `ADD PARTITION FIELD hours(ts)`; old files keep their spec, new writes go hourly, and the planner blends both per query. Optionally `rewrite_data_files` re-clusters hot recent partitions. Zero downtime, zero reload.

**Stack:** Iceberg · Spark SQL · Airflow

### 4. Instant rollback of a bad batch load

**Problem:** A nightly job occasionally emits corrupted rows; restoring from backups took hours while stakeholders saw wrong numbers.

**Solution:** Every load is an atomic snapshot. A post-load DQ check (row counts, null/dup thresholds) runs in Airflow before publishing. On failure, `rollback_to_snapshot` swaps the catalog pointer to the last-good snapshot in milliseconds — no data movement. A 7-day expiration window keeps recent good states available; the DQ gate ensures bad snapshots never become current.

**Stack:** Iceberg · Spark · Airflow · Data Quality checks

---

## Cheat Sheet

**Metadata tree:** `catalog → metadata.json → manifest list → manifest files → data files`

**Core guarantees**
- ACID via atomic **compare-and-swap** on the catalog pointer (optimistic concurrency).
- **Snapshot isolation** — readers pin a snapshot, never blocked by writers.
- **Time travel** — `TIMESTAMP AS OF` / `VERSION AS OF`; rollback in one call.
- No directory `LIST` — planning prunes by manifest + file min/max stats.

**Evolution (all metadata-only, no rewrite)**
- Schema: id-based add / drop / rename / reorder / widen.
- Partition: change spec; old data keeps old spec, new data new spec.
- Hidden partitioning: `days()` `months()` `hours()` `bucket(N, col)` `truncate(N, col)`.

**Write modes**
- **CoW**: rewrite files → fast reads, slow writes → read-heavy/batch.
- **MoR**: delete files → fast writes, slow reads → streaming/CDC. Needs compaction.
- Props: `write.update.mode` / `write.delete.mode` / `write.merge.mode`.

**Catalogs:** REST (default, open) · AWS Glue · Nessie (git-like) · Hive Metastore · JDBC · Hadoop (test only).

**Engines:** Spark (richest) · Flink (streaming) · Trino/Presto (BI) · Dremio · Snowflake · Databricks · Athena · BigQuery · DuckDB.

**Maintenance procedures**
```sql
CALL cat.system.rewrite_data_files(table => 'db.t', strategy => 'sort', sort_order => 'ts');
CALL cat.system.rewrite_manifests('db.t');
CALL cat.system.expire_snapshots('db.t', TIMESTAMP '...');
CALL cat.system.remove_orphan_files(table => 'db.t', older_than => TIMESTAMP '...');
CALL cat.system.rollback_to_snapshot('db.t', <snapshot-id>);
```

**Metadata tables:** `.snapshots` · `.history` · `.files` · `.manifests` · `.partitions`

**Iceberg vs Delta vs Hudi:** Iceberg = open/neutral, best evolution + hidden partitions. Delta = Databricks/Spark-centric, JSON log. Hudi = record-index, fast streaming upserts/CDC.

**Why Iceberg wins:** open at both layers (table spec + REST catalog), no vendor control, backed by Snowflake (Polaris), Databricks (Tabular/UniForm), AWS (S3 Tables), Confluent — **store once, query with any engine, switch vendors without migration.**
