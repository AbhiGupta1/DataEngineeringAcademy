# Trino (PrestoSQL) — Complete Study Guide

## Overview

**Trino** is an open-source, distributed **MPP (Massively Parallel Processing) SQL query engine** designed for fast, interactive analytics over data that lives *anywhere* — object stores (S3/ADLS/GCS), lakehouse table formats (Iceberg, Delta, Hudi), relational databases, and even Kafka or Elasticsearch — **without moving or copying it**.

The core idea: **Trino has no storage of its own.** It is pure compute. You point it at your existing systems via *connectors*, and it runs standard ANSI SQL across all of them, joining data from different sources in a single query (**query federation**).

**The problem it solves:** Traditional warehouses require you to ETL everything into one proprietary store before you can query it. Trino decouples the query engine from storage, so you can run interactive BI/ad-hoc SQL directly on the data lake (Parquet/ORC on S3) at second-to-minute latencies, and federate across silos without a giant ingestion pipeline.

**Where it sits in a modern data platform:**
- The **interactive query / federation layer** of a **lakehouse** — the SQL engine BI tools (Tableau, Superset, Looker, Power BI) connect to.
- The compute half of the "separation of storage and compute" that defines modern platforms. Storage = S3 + Iceberg; catalog = Hive Metastore / AWS Glue / Nessie / Unity; compute = Trino.
- A **data mesh** query fabric — teams keep data in their own stores; Trino gives one SQL front door.

**When to use it:**
- Interactive & ad-hoc analytics over a data lake / lakehouse (Iceberg/Delta on object storage).
- Federated queries joining a warehouse fact table with a live Postgres dimension or a Kafka stream.
- Sub-minute BI dashboards on petabyte-scale columnar files.
- A replacement for slow Hive batch SQL when you need speed but not a proprietary warehouse.

**When to avoid it:**
- **OLTP** — no single-row updates/inserts, no primary keys, no serving traffic.
- Long, fault-tolerant **batch ETL** measured in hours (Spark is better; though Trino's fault-tolerant execution narrows this gap).
- As a **system of record / storage** — it stores nothing.
- Sub-second point lookups on huge datasets — use a key-value store or a serving DB.

---

## Core Concepts

### The engine model
- **In-memory, pipelined, MPP execution.** Trino streams data through operators in memory; it does *not* checkpoint intermediate results to disk between stages like classic MapReduce/Hive. This is why it is fast and also why (by default) it is *not* fault-tolerant — a single worker failure kills the query.
- **ANSI SQL** with a rich type system, window functions, CTEs, lambda/higher-order functions, `UNNEST`, geospatial and ML functions.
- **Push-based, columnar internal execution** with vectorized operators and code generation.

### Logical namespace: Catalog → Schema → Table
Every table is addressed as **`catalog.schema.table`**.
- **Catalog** = a configured instance of a connector (e.g. `hive`, `iceberg_prod`, `pg_orders`, `mysql_crm`). Defined by a `*.properties` file in `etc/catalog/`.
- **Schema** = a namespace inside a catalog (often a database, or a Hive/Glue database).
- **Table** = the actual dataset.

Because catalogs are just connectors, one query can reference `iceberg.sales.orders` and `postgres.crm.customers` at the same time.

### Connector architecture
A **connector** is a plugin (Java SPI) that adapts an external system to Trino. It provides:
- **Metadata** — list schemas/tables/columns.
- **Data location / splits** — how to break a table into parallelizable chunks.
- **Page source** — how to read the actual bytes into Trino's columnar `Page` format.
- **Pushdown** — the ability to push predicates, projections, aggregations, `LIMIT`, and joins *down* into the source so less data comes back.

Popular connectors: Hive, **Iceberg**, **Delta Lake**, Hudi, PostgreSQL, MySQL, SQL Server, Oracle, BigQuery, Snowflake, Redshift, Kafka, Elasticsearch, MongoDB, Cassandra, Kudu, Pinot, Druid, TPCH/TPCDS (built-in benchmark data), and a `memory`/`blackhole` connector for testing.

### Comparison: Trino vs Hive vs Spark SQL

| Dimension | Trino | Hive | Spark SQL |
|---|---|---|---|
| Primary use | Interactive / ad-hoc / federation | Batch SQL warehouse | Batch + streaming ETL, ML |
| Execution | In-memory pipelined MPP | MapReduce / Tez / LLAP | DAG of stages, disk-spilling |
| Latency | Seconds → minutes | Minutes → hours | Minutes (higher startup) |
| Fault tolerance | Off by default (FTE optional) | Yes (task retries) | Yes (RDD lineage, stage retry) |
| Storage | **None** (federated) | HDFS/S3 via metastore | Any (via Spark reads) |
| Federation | First-class, many connectors | Limited | Via source APIs, less native |
| Best at | BI on the lakehouse | Legacy huge batch | Programmatic pipelines & ML |
| Language | SQL only | HQL | SQL + Scala/Python/Java/R |

Rule of thumb: **Trino for reads/analytics/federation; Spark for heavy transforms & ML; Hive is largely legacy** (many shops keep only the Hive *Metastore*, and query it with Trino/Spark).

### Presto → Trino history
- **2012** — Presto created at **Facebook** to replace Hive for interactive queries.
- **2013** — open-sourced.
- **2019** — the original creators (Martin Traverso, Dain Sundstrom, David Phillips) left Facebook and forked the project as **PrestoSQL** under the **Presto Software Foundation**. Facebook kept **PrestoDB** (now under the Linux Foundation).
- **Dec 2020** — PrestoSQL was **renamed Trino** (trademark reasons). Same code lineage, same founders.
- Today there are **two projects**: **Trino** (formerly PrestoSQL, the more actively developed community fork, backed by Starburst) and **PrestoDB** (Facebook/Meta + Linux Foundation, IBM/Ahana lineage). They have diverged; SQL is mostly compatible but connectors and features differ. When people say "Presto" today they usually mean one of these two.

---

## Architecture

Trino runs as a **cluster of a single coordinator and many workers** (all the same JVM binary, role set by config).

```
                       ┌─────────────────────────────────────────┐
   JDBC / ODBC /       │              COORDINATOR                  │
   trino-cli /  ─────► │  • Parse & analyze SQL                     │
   BI tool             │  • Cost-Based Optimizer (uses stats)      │
                       │  • Build distributed plan → stages        │
                       │  • Schedule splits onto workers           │
                       │  • Track query state (no data flows here) │
                       └───────────┬───────────────┬──────────────┘
                                   │ tasks/splits  │
                     ┌─────────────▼──┐   ┌─────────▼───────┐   ┌──────────────┐
                     │   WORKER 1     │   │   WORKER 2      │...│   WORKER N   │
                     │ run tasks,     │◄─►│ exchange data   │◄─►│              │
                     │ read splits,   │   │ (shuffle) over  │   │              │
                     │ pipeline ops   │   │ HTTP            │   │              │
                     └───────┬────────┘   └────────┬────────┘   └──────┬───────┘
                             │ connector reads      │                   │
        ┌────────────────────┼──────────────────────┼───────────────────┼───────┐
        ▼                    ▼                       ▼                   ▼        ▼
   S3/Iceberg          Hive on HDFS            PostgreSQL            Kafka   Elasticsearch
```

**Coordinator** — the brain. One per cluster (can be HA). It parses SQL, analyzes and optimizes it (CBO), splits the logical plan into **stages**, breaks stages into **tasks**, breaks table scans into **splits**, and schedules those onto workers. It never touches the actual row data — only control-plane traffic. The CLI/BI tool talks only to the coordinator (via the **Discovery** service that workers register with).

**Worker** — the muscle. Executes tasks, uses connectors to read **splits** from sources, runs the pipelined operators (scan → filter → project → join → aggregate), and exchanges (shuffles) intermediate data with other workers over HTTP. More workers = more parallelism.

**Execution hierarchy:**
- **Query** → the whole SQL statement.
- **Stage** → a tree of stages models the distributed plan; data flows up between stages via **exchanges**. A `GROUP BY` or `JOIN` creates a shuffle boundary → a new stage.
- **Task** → a stage instance running on one worker.
- **Pipeline / Driver** → a chain of operators within a task; multiple drivers run in parallel per task.
- **Split** → a unit of work over a chunk of input data (e.g. one Parquet file / row-group range). Splits are the finest schedulable unit; parallelism ≈ number of splits × drivers.

**Exchanges** move data between stages: **broadcast** (send small side to all nodes), **partitioned/hash** (repartition by key for joins/aggregations), and **gather** (collect final results to the output stage).

### Memory management & spilling
Trino tracks memory per query in **pools**:
- **User memory** — memory a query *needs* for its data (hash tables for joins/aggregations).
- **System memory** — engine overhead (buffers, readers).

Key limits (config / session):
- `query.max-memory-per-node` — per-worker cap for a single query.
- `query.max-memory` — cluster-wide cap for a single query (distributed).
- If a query exceeds its limit it is **killed** unless **spill-to-disk** is enabled.

**Spilling:** `spill-enabled=true` lets memory-heavy operators (hash aggregations, joins, sorts, window functions) **spill intermediate state to local disk** (`spiller-spill-path`) instead of failing with `EXCEEDED_LOCAL_MEMORY_LIMIT`. It trades speed for the ability to finish large queries — analogous to Spark's disk spill, but Trino prefers to stay in memory.

**Fault-Tolerant Execution (FTE)** — since Trino 391+, an *optional* mode (`retry-policy=TASK` or `QUERY`) where intermediate exchange data is written to a spooling store (S3/HDFS) so failed tasks retry without restarting the whole query. This makes Trino viable for longer batch ETL at the cost of latency. Off by default because it slows interactive queries.

### Cost-Based Optimizer (CBO) & statistics
Trino's optimizer uses **table/column statistics** (row counts, NDV/distinct values, null fractions, min/max, data size) to make smart decisions:
- **Join reordering** — pick the cheapest join order.
- **Join distribution** — choose **broadcast** (replicate small side) vs **partitioned/repartitioned** (hash-shuffle both sides) based on estimated sizes.
- Predicate/aggregation **pushdown** and dynamic filtering.

Stats come from the connector: Iceberg/Delta keep them in table metadata; for Hive you run `ANALYZE`. **Dynamic filtering** builds a filter from the small (build) side of a join at runtime and pushes it into the large-side scan, pruning splits/files/partitions before reading — a huge win for star-schema queries.

---

## Hands-on / Code

### Cluster config (coordinator `etc/config.properties`)
```properties
coordinator=true
node-scheduler.include-coordinator=false
http-server.http.port=8080
discovery.uri=http://coordinator:8080

query.max-memory=50GB
query.max-memory-per-node=8GB
```

### Worker config
```properties
coordinator=false
http-server.http.port=8080
discovery.uri=http://coordinator:8080
query.max-memory-per-node=8GB
```

### Enable spill & fault-tolerant execution
```properties
# spill
spill-enabled=true
spiller-spill-path=/mnt/spill
max-spill-per-node=100GB

# fault-tolerant execution (optional, for batch)
retry-policy=TASK
exchange.compression-enabled=true
# + configure an exchange spooling filesystem (e.g. S3) via exchange-manager.properties
```

### Catalog files — one connector each (`etc/catalog/`)
```properties
# etc/catalog/iceberg.properties
connector.name=iceberg
iceberg.catalog.type=glue
fs.native-s3.enabled=true
s3.region=us-east-1
```
```properties
# etc/catalog/postgres.properties
connector.name=postgresql
connection-url=jdbc:postgresql://pg-host:5432/orders
connection-user=trino
connection-password=${ENV:PG_PASSWORD}
```
```properties
# etc/catalog/kafka.properties
connector.name=kafka
kafka.table-names=events
kafka.nodes=broker1:9092,broker2:9092
```

### Run with Docker (single node) and the CLI
```bash
docker run -d --name trino -p 8080:8080 trinodb/trino
docker exec -it trino trino
# or the standalone CLI jar:
./trino --server localhost:8080 --catalog iceberg --schema sales
```

### SQL — explore the namespace
```sql
SHOW CATALOGS;
SHOW SCHEMAS FROM iceberg;
SHOW TABLES FROM iceberg.sales;
DESCRIBE iceberg.sales.orders;
```

### Federated cross-source join (the killer feature)
```sql
-- Join a lakehouse fact table (Iceberg on S3) to a live Postgres dimension
SELECT c.region, sum(o.amount) AS revenue
FROM iceberg.sales.orders   o          -- Parquet on S3
JOIN postgres.crm.customers c          -- live operational DB
  ON o.customer_id = c.id
WHERE o.order_date >= DATE '2025-01-01'
GROUP BY c.region
ORDER BY revenue DESC;
```

### Iceberg DDL / DML & time travel
```sql
CREATE TABLE iceberg.sales.orders (
  order_id BIGINT, customer_id BIGINT, amount DECIMAL(12,2), order_date DATE
)
WITH (format = 'PARQUET', partitioning = ARRAY['month(order_date)']);

INSERT INTO iceberg.sales.orders VALUES (1, 42, 99.90, DATE '2025-06-01');

-- time travel & snapshot inspection
SELECT * FROM iceberg.sales.orders FOR VERSION AS OF 8172309124;
SELECT * FROM iceberg.sales."orders$snapshots";
ALTER TABLE iceberg.sales.orders EXECUTE optimize;   -- compact small files
```

### Statistics for the CBO
```sql
-- Hive connector: gather stats so the optimizer can plan joins well
ANALYZE hive.sales.orders;

-- inspect what the optimizer sees
SHOW STATS FOR iceberg.sales.orders;

-- see the distributed plan and cost estimates
EXPLAIN (TYPE DISTRIBUTED) SELECT ...;
EXPLAIN ANALYZE SELECT ...;   -- actual runtime stats after execution
```

### Session tuning
```sql
SET SESSION query_max_memory_per_node = '12GB';
SET SESSION join_distribution_type = 'AUTOMATIC';   -- let CBO pick broadcast vs partitioned
SET SESSION join_reordering_strategy = 'AUTOMATIC';
SET SESSION redistribute_writes = true;
```

---

## Q&A

### Basic

**Q: What is Trino and how is it different from a database?**
A: Trino is a distributed MPP SQL query engine — pure *compute* with **no storage of its own**. A database owns and stores its data; Trino queries data that lives in *other* systems (S3, Iceberg, Postgres, Kafka…) through connectors. It's the SQL/analytics layer of a lakehouse, not a system of record.

**Q: What is the difference between the coordinator and a worker?**
A: The **coordinator** is the brain: it parses, analyzes, optimizes (CBO), and schedules the query, and tracks its state — but no row data flows through it. **Workers** are the muscle: they read splits from the sources via connectors, run the pipelined operators, and shuffle intermediate data among themselves. One coordinator, many workers.

**Q: What does `catalog.schema.table` mean?**
A: Trino's three-part fully-qualified name. **Catalog** = a configured connector instance (e.g. `iceberg`, `postgres`). **Schema** = a namespace/database inside it. **Table** = the dataset. Different catalogs point at different systems, which is what enables federation.

**Q: Does Trino store any data?**
A: No. It is stateless with respect to your data — it holds only query state and in-flight intermediate results in memory. All persistent data lives in the external sources. This "no storage" design is what lets it federate and what makes storage/compute separation clean.

**Q: What is a connector?**
A: A plugin that teaches Trino how to talk to an external system — how to list its metadata, split its data for parallel reads, read bytes into Trino's columnar pages, and push predicates/aggregations down into the source. Adding a data source = adding/configuring a connector.

**Q: Is Trino the same as Presto?**
A: They share a lineage. Presto was created at Facebook (2012). In 2019 the founders forked it as PrestoSQL, renamed **Trino** in 2020. Facebook's version continued as **PrestoDB**. Today they're two separate, diverged projects; "Presto" colloquially refers to one of them.

### Intermediate

**Q: Walk through what happens when I submit a query.**
A: The CLI/BI tool sends SQL to the **coordinator**. It parses → analyzes (resolves catalogs/tables/types) → optimizes with the **CBO** using stats → produces a distributed plan of **stages**. Each stage becomes **tasks** on workers; each table scan becomes **splits**. Workers pull splits, run pipelined operators, and **exchange** (shuffle) data between stages over HTTP. Results gather to the output stage and stream back to the client.

**Q: Explain stages, tasks, and splits.**
A: A **stage** is a level of the distributed plan (shuffle boundaries — joins/aggregations — separate stages). A **task** is one stage running on one worker. A **split** is the smallest unit of input work (e.g. a chunk/row-group of a Parquet file). Parallelism comes from many splits processed by many drivers across many workers.

**Q: How does Trino manage memory, and what is spilling?**
A: Each query has user + system memory tracked against `query.max-memory-per-node` and cluster-wide `query.max-memory`. Exceeding a limit kills the query with `EXCEEDED_LOCAL_MEMORY_LIMIT` — unless **spilling** is enabled (`spill-enabled=true`), which lets hash joins/aggregations/sorts write intermediate state to local disk and continue, trading speed for completion.

**Q: Why is Trino fast, and what's the trade-off?**
A: It's **in-memory and pipelined** — data streams through vectorized operators without checkpointing to disk between stages (unlike MapReduce/Hive), plus predicate/projection pushdown and columnar reads. The trade-off: by default it's **not fault-tolerant** — losing a worker kills the query — because there are no persisted intermediate results. Fault-Tolerant Execution is an optional mode that restores retries at a latency cost.

**Q: What is pushdown and why does it matter?**
A: Pushdown moves work *into the source*. **Predicate pushdown** sends `WHERE` filters to Postgres/Iceberg so less data returns; **projection pushdown** reads only needed columns; **aggregate/limit pushdown** compute partial results at the source. Less data crosses the wire and less work runs in Trino — often the single biggest performance factor for JDBC and columnar connectors.

**Q: How does the CBO decide broadcast vs partitioned joins?**
A: Using **statistics** (row counts, sizes, NDV). If one side is small enough, it **broadcasts** that side to every worker (no shuffle of the big side). If both are large, it **repartitions/hash-shuffles** both by the join key. `join_distribution_type=AUTOMATIC` lets the CBO choose; good stats are essential for the right pick.

**Q: What is dynamic filtering?**
A: At runtime Trino builds a filter from the small **build** side of a join (the set of join-key values) and pushes it into the large **probe** side's scan, so the large table's splits/files/partitions that can't match are skipped before reading. It's a major speedup for star-schema/fact-dimension queries.

### Advanced

**Q: When would you enable Fault-Tolerant Execution, and how does it work?**
A: For **long batch ETL** where restarting a multi-hour query on a single worker failure is unacceptable. Set `retry-policy=TASK` (or `QUERY`) and configure an **exchange manager** that spools intermediate exchange data to durable storage (S3/HDFS). Failed tasks then re-run from spooled inputs instead of restarting the whole query. It adds I/O and latency, so you keep it **off** for interactive workloads and run FTE on a separate batch cluster/resource group.

**Q: How would you tune a slow join?**
A: 1) Ensure **statistics** exist (`ANALYZE` / `SHOW STATS`) so the CBO plans correctly. 2) Check `EXPLAIN (TYPE DISTRIBUTED)` for join order/distribution. 3) Let `join_reordering_strategy=AUTOMATIC` and `join_distribution_type=AUTOMATIC` do their job. 4) Confirm **dynamic filtering** is kicking in. 5) Push filters into partitioned/columnar layouts (partition pruning). 6) If it OOMs, enable **spill** or raise per-node memory. 7) Add workers for more parallelism.

**Q: How do resource groups help multi-tenant clusters?**
A: **Resource groups** partition cluster capacity (CPU/memory/concurrency) and queue queries by user/source/tags, so a heavy ad-hoc query can't starve dashboards. You configure hierarchical groups with soft/hard memory limits, max concurrency, and scheduling weights/priority — essential when many teams share one Trino cluster.

**Q: Compare Trino and Spark SQL for lakehouse analytics.**
A: **Trino** excels at low-latency interactive/federated SQL — fast startup, MPP pipelining, many connectors, ideal for BI and ad-hoc. **Spark** excels at heavy, fault-tolerant batch transforms, streaming, and ML with a programmatic API (Scala/Python). Common pattern: Spark writes/compacts the Iceberg/Delta tables; Trino serves interactive reads on top. Trino's FTE narrows the batch gap but Spark remains stronger for large stateful pipelines.

**Q: Why keep the Hive Metastore if you've moved off Hive?**
A: The **Hive Metastore (HMS)** is the de-facto standard *catalog* mapping table names → schemas → file locations on object storage. Trino, Spark, Flink, and others all read it. So even after retiring Hive-the-execution-engine, the metastore (or AWS Glue / Nessie / Unity Catalog) survives as the shared metadata layer that lets multiple engines see the same tables.

**Q: What are the failure and memory pitfalls of Trino at scale?**
A: (1) `EXCEEDED_LOCAL_MEMORY_LIMIT` on big aggregations/joins — fix with spill or memory tuning; (2) query death on worker loss without FTE; (3) **too many small files** on the lake killing scan performance (compact with Iceberg `OPTIMIZE`); (4) missing/stale **statistics** producing bad join plans; (5) JDBC connectors without pushdown pulling entire tables; (6) coordinator as a single point of scheduling pressure under high concurrency (mitigate with resource groups / HA coordinators).

### Scenario-based

**Q: A dashboard joining an S3 fact table with a Postgres dimension is slow. Diagnose.**
A: Run `EXPLAIN ANALYZE`. Likely causes: (a) the Postgres side isn't getting **predicate pushdown**, so Trino pulls the whole table — verify with the plan and add filters that push down; (b) missing **stats** on the Iceberg fact table so the CBO chose a bad join distribution — `ANALYZE`/`SHOW STATS`; (c) no **dynamic filtering** pruning the fact scan; (d) tiny Parquet files — compact via `ALTER TABLE ... EXECUTE optimize`; (e) the small dimension should be **broadcast** — set/confirm `join_distribution_type`.

**Q: Analysts overwhelm the cluster and BI dashboards stall. What do you do?**
A: Introduce **resource groups**: a high-priority group with guaranteed capacity for BI dashboards, a separate lower-weight group for ad-hoc analysts with concurrency + memory caps and queuing. Optionally route long/heavy queries to a batch cluster with FTE. This isolates workloads so interactive users aren't blocked.

**Q: You must run a 3-hour transformation in Trino that keeps failing on worker restarts. What now?**
A: Either move it to Spark, or run it on a **Fault-Tolerant Execution** cluster: `retry-policy=TASK`, an S3-backed exchange manager, exchange compression on. Tasks then retry from spooled data instead of restarting the whole query. Keep this on a dedicated batch cluster so interactive latency elsewhere isn't hurt.

---

## Real-World Scenarios

### 1) Lakehouse serving layer (Spark writes, Trino reads)
**Problem:** A retailer lands raw events in S3 and needs both heavy nightly transforms *and* fast BI dashboards on the results.
**Solution:** **Airflow** schedules a nightly **Spark** job that reads raw JSON, transforms it, and writes/compacts **Iceberg** tables on S3, registering them in **AWS Glue**. **Trino** points at the same Glue catalog and Iceberg tables; **Superset/Tableau** connect to Trino via JDBC for interactive dashboards. Spark owns the write/compaction path; Trino owns the low-latency read path — one storage, two engines, no data copy.
**Stack:** Spark, Iceberg, S3, AWS Glue, Airflow, Trino, Superset.

### 2) Federated 360° customer view without a pipeline
**Problem:** Sales sits in Salesforce-exported Parquet on S3, live orders in PostgreSQL, and clickstream in Kafka. Leadership wants a unified query *today*, before any ETL is built.
**Solution:** Configure three Trino catalogs (`hive`/`iceberg` for S3, `postgresql`, `kafka`). A single federated SQL joins the S3 sales fact to the Postgres customer dimension and enriches with recent Kafka events — no ingestion job. Later, the frequently-run parts are materialized into Iceberg for speed, but the federation gives immediate value.
**Stack:** Trino, S3/Iceberg, PostgreSQL, Kafka.

### 3) Migrating off slow Hive batch SQL
**Problem:** Legacy Hive-on-Tez dashboards take 10+ minutes; analysts are frustrated.
**Solution:** Keep the **Hive Metastore** as the catalog, but query the same HDFS/S3 tables with **Trino**. Convert hot tables to **Iceberg/Parquet**, run `ANALYZE` for CBO stats, and enable dynamic filtering. Interactive queries drop to seconds. Heavy nightly rollups stay on Spark/Hive; only the interactive layer moves to Trino.
**Stack:** Trino, Hive Metastore, HDFS/S3, Iceberg, Spark.

### 4) Data mesh query fabric
**Problem:** Each domain team owns its own store (one on Snowflake, one on BigQuery, one on Iceberg/S3). A central analytics team needs cross-domain reports without centralizing all data.
**Solution:** A shared **Trino** cluster with per-domain connectors (`snowflake`, `bigquery`, `iceberg`) exposes every domain's product as `catalog.schema.table`. Governed via **resource groups** and access control. Cross-domain SQL federates on demand; each team keeps ownership and storage of its data — the mesh principle, with Trino as the single SQL front door.
**Stack:** Trino, Snowflake, BigQuery, Iceberg/S3, resource groups.

---

## Cheat Sheet

**Identity:** MPP distributed SQL engine • pure compute • **no storage** • ANSI SQL • federation across many sources.

**Cluster:** 1 **Coordinator** (parse/analyze/optimize/schedule, no data) + N **Workers** (read splits, run operators, shuffle). Same binary, role via `coordinator=true/false`.

**Namespace:** `catalog.schema.table`. Catalog = connector instance (`etc/catalog/*.properties`).

**Execution:** Query → **Stages** (shuffle boundaries) → **Tasks** (stage on a worker) → **Splits** (smallest input unit) → **Drivers/Operators** (pipelined, in-memory, columnar). **Exchanges** = broadcast / partitioned / gather.

**Memory:** `query.max-memory-per-node`, `query.max-memory`. OOM → `EXCEEDED_LOCAL_MEMORY_LIMIT`. Fix: `spill-enabled=true` (join/agg/sort/window spill to disk).

**Fault tolerance:** OFF by default (in-memory → worker loss kills query). Optional **FTE**: `retry-policy=TASK|QUERY` + spooling exchange manager for batch.

**CBO:** uses stats (rows, NDV, size) → join reorder + broadcast-vs-partitioned. `ANALYZE table` / `SHOW STATS FOR t`. **Dynamic filtering** prunes the big side from the small side at runtime.

**Pushdown:** predicate / projection / aggregate / limit into the source — biggest single perf lever.

**Key SQL:** `SHOW CATALOGS/SCHEMAS/TABLES`, `EXPLAIN (TYPE DISTRIBUTED)`, `EXPLAIN ANALYZE`, `SET SESSION join_distribution_type='AUTOMATIC'`, Iceberg `FOR VERSION AS OF`, `ALTER TABLE ... EXECUTE optimize`.

**History:** Presto @ Facebook 2012 → fork PrestoSQL 2019 → renamed **Trino** 2020 (Starburst). **PrestoDB** = Meta/Linux Foundation branch.

**Use for:** interactive BI on lakehouse • federation • ad-hoc • data mesh. **Avoid for:** OLTP • system of record • long fault-sensitive batch (prefer Spark).

**vs Hive:** faster, in-memory, no MR. **vs Spark:** interactive/federation vs batch/ML. Common combo: Spark writes Iceberg, Trino reads it.
