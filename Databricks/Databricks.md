# Databricks — Complete Study Guide

## Overview

**Databricks** is a **unified, cloud-based lakehouse platform** built by the original creators of Apache Spark, Delta Lake, and MLflow. It runs on top of AWS, Azure, and GCP and combines the cheap, open storage of a **data lake** (object storage + Parquet/Delta files) with the reliability, ACID transactions, governance, and performance of a **data warehouse** — the "**lakehouse**" architecture.

**The problem it solves.** Classic architectures split data across two stacks: a lake (S3/ADLS/GCS holding raw files, good for ML and cheap storage but no transactions or governance) and a separate warehouse (Snowflake/Redshift, good for BI SQL but expensive and closed). You copy data between them, run two governance models, and pay twice. The lakehouse collapses these into **one copy of data in open formats** that serves data engineering, streaming, SQL/BI, and machine learning — governed once by **Unity Catalog**.

**Where it sits in a modern data platform.** Databricks is the **compute and processing layer** sitting directly on your cloud object storage. It ingests from Kafka/Kinesis/Event Hubs and cloud files (Auto Loader), transforms with Spark/DLT into a **medallion** (bronze → silver → gold) layout, serves BI via **Databricks SQL**, and powers ML via **MLflow** — while dbt, Airflow, Fivetran, Power BI, and Tableau plug in around it.

**When to use it**
- Large-scale ETL/ELT over semi-structured or huge datasets (TB–PB), especially with Spark.
- Unified batch + streaming pipelines, ML, and BI on one governed copy of data.
- You want **open formats** (Delta/Parquet/Iceberg) and no vendor lock-in on storage.

**When to avoid / reconsider**
- Small data (GBs) with pure SQL BI needs — a warehouse like Snowflake/BigQuery may be simpler and cheaper.
- Sub-second OLTP / transactional workloads — Databricks is analytical, not an operational database.
- Teams with no Spark/Python skill and only ad-hoc dashboards — the learning curve may not pay off.

---

## Core Concepts

| Concept | What it is |
|---|---|
| **Lakehouse** | One architecture: data-lake storage (object store, open files) + warehouse features (ACID, governance, indexing, BI). |
| **Delta Lake** | Open storage layer: Parquet data files + a **transaction log** (`_delta_log`) giving ACID, time travel, schema enforcement, MERGE. |
| **Workspace** | The collaborative environment (notebooks, jobs, dashboards, repos) — the UI/organizational unit. |
| **Cluster / Compute** | The Spark cluster (driver + workers) that runs your code. |
| **DBFS** | Databricks File System — an abstraction over cloud object storage mounted at `/`. |
| **Unity Catalog** | Central governance: 3-level namespace, permissions, lineage, discovery across workspaces. |
| **Photon** | Vectorized C++ query engine that transparently accelerates SQL/DataFrame workloads. |
| **Jobs / Workflows** | The native orchestrator for scheduling multi-task pipelines. |
| **DLT** | Delta Live Tables — declarative pipeline framework with managed dependencies and data quality. |
| **Auto Loader** | Incremental, exactly-once file ingestion (`cloudFiles` source) from object storage. |

**Control plane vs data plane.** Databricks runs a **control plane** (Databricks-managed: web UI, job scheduler, notebooks, cluster manager, Unity Catalog metadata) and a **data plane** (compute clusters run **in your cloud account/VPC**, data stays in **your** object storage). Your data never leaves your cloud tenant — Databricks orchestrates the compute.

### Clusters: all-purpose vs job

| | **All-purpose (interactive)** | **Job (automated)** |
|---|---|---|
| Purpose | Interactive dev in notebooks, ad-hoc analysis | Run a scheduled/triggered job |
| Lifecycle | Long-lived, shared by many users | Created for the run, **terminated after** |
| Cost | More expensive (DBUs); idle time costs money | Cheaper per-DBU; ephemeral |
| Best for | Exploration, collaboration | Production pipelines |

- **Autoscaling**: min/max worker range; Databricks adds/removes workers based on load. **Enhanced autoscaling** in DLT scales down aggressively to save cost.
- **Access modes**: *Single user* (assigned identity, full language support), *Shared* (multi-user, process isolation, required for fine-grained Unity Catalog on legacy compute).
- **Serverless compute**: Databricks-managed, instant-start pools (SQL warehouses, jobs, notebooks) — no cluster to configure or wait for.

### Medallion architecture (bronze / silver / gold)

A data-design pattern that incrementally improves data quality across layers:

| Layer | Content | Typical operations |
|---|---|---|
| **Bronze** | Raw ingested data, as-is (append-only), schema-on-read | Auto Loader ingest, add ingest metadata |
| **Silver** | Cleaned, conformed, deduplicated, joined | Filter, cast, dedupe, enforce schema, quality checks |
| **Gold** | Business-level aggregates, ready for BI/ML | Aggregations, dimensional models, features |

---

## Architecture

```
                     ┌─────────────────────── DATABRICKS CONTROL PLANE (Databricks-managed) ──────────────────────┐
                     │  Web UI · Notebooks · Job scheduler · Cluster manager · Unity Catalog metastore · REST API │
                     └───────────────────────────────────────┬───────────────────────────────────────────────────┘
                                                              │  (orchestrates, holds metadata only)
   ┌──────────────────────────────────────────────────────── │ ─────────────────────────── YOUR CLOUD ACCOUNT ───┐
   │  DATA PLANE (compute in your VPC)                        ▼                                                     │
   │                                                                                                               │
   │   Sources ──► Auto Loader / Kafka ──►  ┌─────────┐    ┌─────────┐    ┌─────────┐                              │
   │   (S3 files,   (cloudFiles)            │ BRONZE  │ ─► │ SILVER  │ ─► │  GOLD   │ ──► Databricks SQL / BI      │
   │    Kafka,                              │ raw     │    │ clean   │    │ agg     │ ──► MLflow / ML features     │
   │    JDBC)      Photon-accelerated Spark └────┬────┘    └────┬────┘    └────┬────┘                              │
   │                                             │              │              │                                  │
   │                                     ┌───────┴──────────────┴──────────────┴────────┐                         │
   │                                     │  DELTA LAKE  (Parquet + _delta_log)  on       │                         │
   │                                     │  OBJECT STORAGE  (S3 / ADLS / GCS)            │  ← your data, open fmt   │
   │                                     └───────────────────────────────────────────────┘                        │
   └───────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

**Unity Catalog 3-level namespace.** Objects are addressed as `catalog.schema.table` (a.k.a. `catalog.database.table`). A **metastore** (one per region) sits above catalogs and is attached to workspaces:

```
metastore  (one per cloud region)
└── catalog          e.g.  prod
    └── schema        e.g.  sales        (== database)
        └── table/view/volume/model/function   e.g.  orders
```

`SELECT * FROM prod.sales.orders`. Unity Catalog gives centralized **access control** (ANSI `GRANT`/`REVOKE`), automatic **column- and table-level lineage**, data discovery/search, **Delta Sharing**, audit logs, and **Volumes** for governing non-tabular files.

---

## Hands-on / Code

**Read a stream of new files incrementally (Auto Loader → Bronze):**
```python
from pyspark.sql.functions import current_timestamp, input_file_name

bronze = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/Volumes/prod/ops/_schema/orders")
    .option("cloudFiles.inferColumnTypes", "true")
    .load("s3://raw-landing/orders/")
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", input_file_name()))

(bronze.writeStream
    .option("checkpointLocation", "/Volumes/prod/ops/_ckpt/bronze_orders")
    .trigger(availableNow=True)          # process backlog then stop (cheap batch-like)
    .toTable("prod.sales.bronze_orders"))
```

**Delta MERGE (upsert) — the workhorse of Silver:**
```sql
MERGE INTO prod.sales.silver_orders  t
USING staged_updates                 s
  ON t.order_id = s.order_id
WHEN MATCHED AND s.op = 'delete' THEN DELETE
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

**Time travel & maintenance:**
```sql
SELECT * FROM prod.sales.orders VERSION AS OF 42;
SELECT * FROM prod.sales.orders TIMESTAMP AS OF '2026-07-01';

OPTIMIZE prod.sales.orders ZORDER BY (customer_id);   -- compaction + data skipping
VACUUM  prod.sales.orders RETAIN 168 HOURS;           -- purge old files (>=7 days default)
```

**Declarative pipeline with Delta Live Tables (DLT):**
```python
import dlt
from pyspark.sql.functions import col

@dlt.table(comment="Raw orders")
def bronze_orders():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .load("s3://raw-landing/orders/"))

@dlt.table
@dlt.expect_or_drop("valid_amount", "amount > 0")     # data-quality expectation
def silver_orders():
    return (dlt.read_stream("bronze_orders")
            .dropDuplicates(["order_id"])
            .withColumn("amount", col("amount").cast("double")))
```

**Unity Catalog governance:**
```sql
CREATE CATALOG IF NOT EXISTS prod;
CREATE SCHEMA  prod.sales;
GRANT USAGE   ON CATALOG prod           TO `analysts`;
GRANT SELECT  ON TABLE prod.sales.orders TO `analysts`;
-- Row/column security via dynamic views:
CREATE VIEW prod.sales.orders_masked AS
SELECT order_id,
       CASE WHEN is_account_group_member('pii_readers') THEN email
            ELSE '***' END AS email
FROM prod.sales.orders;
```

**Databricks Asset Bundle (`databricks.yml`) — deploy pipelines/jobs as code:**
```yaml
bundle:
  name: sales_pipeline
resources:
  jobs:
    daily_sales:
      name: daily-sales-etl
      tasks:
        - task_key: transform
          notebook_task: { notebook_path: ./src/transform.py }
          job_cluster_key: main
      job_clusters:
        - job_cluster_key: main
          new_cluster: { spark_version: "15.4.x-scala2.12", num_workers: 4 }
targets:
  dev:  { mode: development, workspace: { host: https://adb-dev.cloud.databricks.com } }
  prod: { mode: production,  workspace: { host: https://adb-prod.cloud.databricks.com } }
```
```bash
databricks bundle validate
databricks bundle deploy -t prod
databricks bundle run daily_sales -t prod
```

**Track an ML model with MLflow:**
```python
import mlflow, mlflow.sklearn
from sklearn.ensemble import RandomForestClassifier

mlflow.set_registry_uri("databricks-uc")            # register into Unity Catalog
with mlflow.start_run():
    model = RandomForestClassifier(n_estimators=200).fit(X_train, y_train)
    mlflow.log_param("n_estimators", 200)
    mlflow.log_metric("auc", auc)
    mlflow.sklearn.log_model(model, "model",
        registered_model_name="prod.ml.churn")
```

---

## Q&A

### Basic

**Q: What is Databricks?**
A: A unified analytics platform built on Apache Spark and Delta Lake that implements the **lakehouse** architecture — combining data-lake storage (cheap, open, object storage) with warehouse features (ACID transactions, governance, BI, indexing). It runs on AWS, Azure, and GCP and supports data engineering, streaming, SQL/BI, and machine learning on one governed copy of data.

**Q: What is a lakehouse?**
A: An architecture that puts warehouse-grade management features **directly on top of data-lake storage**. Instead of copying data from a lake into a separate warehouse, you keep one copy in open formats (Delta/Parquet) and get ACID transactions, schema enforcement, time travel, governance, and fast SQL over it. Databricks pioneered the term.

**Q: What is Delta Lake and how does it relate to Databricks?**
A: Delta Lake is the open storage format underlying the lakehouse: Parquet data files plus a JSON/checkpoint **transaction log** (`_delta_log`) that provides ACID guarantees, time travel, schema enforcement/evolution, and `MERGE`. Databricks tables are Delta tables by default. Delta Lake is open source; Databricks adds Photon, Unity Catalog, and managed services around it.

**Q: What is a Databricks workspace?**
A: The collaborative environment where users work — it holds notebooks, dashboards, jobs, ML experiments, Git repos, and cluster configs, with role-based access. A workspace is deployed into a cloud region and attached to a Unity Catalog metastore.

**Q: What is DBFS?**
A: The **Databricks File System** — a distributed filesystem abstraction mounted at `/` that sits over your cloud object storage (S3/ADLS/GCS). It lets you reference storage with paths like `/mnt/...` or `dbfs:/...`. Modern practice favors **Unity Catalog Volumes** and direct cloud URIs over the legacy DBFS root, which is being de-emphasized for governance reasons.

**Q: What is a notebook in Databricks?**
A: A web-based interactive document of executable cells supporting Python, SQL, Scala, and R **in the same notebook** (via `%python`, `%sql`, `%scala`, `%md` magics). Notebooks attach to a cluster, support real-time co-editing, comments, version history, and Git integration, and can be run as job tasks.

### Intermediate

**Q: Difference between an all-purpose cluster and a job cluster?**
A: An **all-purpose (interactive)** cluster is long-lived, shared by users, and used for interactive notebook development — you pay for idle time. A **job cluster** is created when a job starts and **terminated when it finishes**, so it's cheaper per-DBU and isolated. Rule of thumb: interactive/exploration → all-purpose; scheduled production → job clusters (or serverless).

**Q: How does autoscaling work?**
A: You set a **min/max** worker range. Databricks monitors pending Spark tasks and shuffle load and adds workers when work is queued, removing them when idle. It reduces cost vs a fixed large cluster while absorbing bursts. DLT's **enhanced autoscaling** additionally scales down more aggressively for streaming. Note the **driver** never autoscales — only workers.

**Q: What is Photon?**
A: A **vectorized query engine written in C++** that transparently replaces parts of Spark's JVM execution for SQL and DataFrame operations. It's column-oriented and SIMD-optimized, giving large speedups (often 2–3×+) on scans, joins, and aggregations with **no code change** — you just enable Photon-enabled compute. It powers Databricks SQL warehouses.

**Q: Explain the 3-level namespace in Unity Catalog.**
A: `catalog.schema.table`. A **metastore** (one per region) sits above and is shared across workspaces; under it, **catalogs** are the top isolation boundary (e.g. `dev`/`prod`), **schemas** (databases) group tables, and **tables/views/volumes/models/functions** are the leaf objects. This replaces the old 2-level `database.table` (Hive) model and enables cross-workspace governance.

**Q: What is Auto Loader?**
A: An incremental ingestion feature (`cloudFiles` source) that efficiently loads **new files** from object storage as they arrive — using either file notification (SNS/SQS, Event Grid) or directory listing to discover files, tracking processed files in a checkpoint for **exactly-once** ingestion, with schema inference and evolution. It scales to millions of files far better than naively re-listing a directory.

**Q: What is the medallion architecture?**
A: A layered design: **Bronze** (raw ingested data, append-only), **Silver** (cleaned, deduplicated, conformed, joined), **Gold** (business aggregates/marts for BI and ML). Each layer is a set of Delta tables. It gives reproducibility (re-derive silver/gold from bronze), incremental quality, and clear lineage.

**Q: What is Delta Live Tables (DLT)?**
A: A **declarative** framework for building reliable pipelines. You define tables/views as functions returning DataFrames; DLT infers dependencies, builds the DAG, manages the compute, handles incremental/streaming updates, enforces **data-quality expectations** (`@dlt.expect`), and provides monitoring, retries, and automatic recovery. You focus on *what* the data should be, not *how* to orchestrate it.

**Q: What are Databricks SQL and SQL warehouses?**
A: **Databricks SQL** is the BI/analytics experience: a SQL editor, dashboards, alerts, and a query catalog over lakehouse tables. **SQL warehouses** are the compute that runs those queries — Photon-powered, elastic clusters optimized for concurrent BI. **Serverless SQL warehouses** start in seconds and autoscale, ideal for spiky dashboard traffic. BI tools (Power BI, Tableau, dbt) connect to them via JDBC/ODBC.

### Advanced

**Q: How does Delta Lake provide ACID transactions on object storage?**
A: Through the **transaction log** (`_delta_log`). Each commit writes an ordered JSON file describing added/removed data files (an atomic action set). Readers reconstruct table state by replaying the log (periodically checkpointed to Parquet). Concurrency uses **optimistic concurrency control** with **mutual-exclusion on log filenames** (e.g. `00000000000000000005.json`) — two writers can't both create the same version, so one retries. This gives serializable/snapshot isolation on eventually-consistent stores.

**Q: What is Z-Ordering / Liquid Clustering and why does it matter?**
A: **Z-Ordering** (`OPTIMIZE ... ZORDER BY`) colocates related data in the same files by a space-filling curve, so queries filtering on those columns skip most files (**data skipping** via file-level min/max stats). **Liquid Clustering** is the newer replacement — you declare `CLUSTER BY` columns once and Databricks incrementally maintains clustering without manual re-partitioning or re-Z-ordering, and it's changeable over time. Both cut scan volume dramatically.

**Q: How does Databricks handle streaming exactly-once semantics?**
A: Structured Streaming + Delta gives end-to-end exactly-once via (1) a **checkpoint** recording source offsets and progress, (2) **idempotent, transactional writes** to the Delta sink (each micro-batch commits atomically with its batch id), and (3) Auto Loader's file-tracking for the source. On failure, it replays from the last committed offset without duplicating output. `foreachBatch` + `MERGE` extends this to upsert sinks.

**Q: When would you choose DLT over hand-written Structured Streaming jobs + Workflows?**
A: Choose **DLT** when you want declarative pipelines with built-in dependency management, data-quality expectations, automatic incremental processing, schema handling, and managed recovery/monitoring — less boilerplate, faster to production. Choose **hand-written streaming + Workflows** when you need fine-grained control over triggers, custom sinks/sources, complex stateful logic, or integration patterns DLT doesn't yet express. Many teams use DLT for the medallion core and custom jobs at the edges.

**Q: What are Databricks Asset Bundles (DABs)?**
A: An IaC/CI-CD mechanism to package a project's resources — jobs, DLT pipelines, notebooks, ML models, cluster configs — as YAML (`databricks.yml`) that's version-controlled and deployed via the Databricks CLI to multiple **targets** (dev/staging/prod). They replace ad-hoc UI configuration with reproducible, reviewable, environment-parameterized deployments, and integrate cleanly into GitHub Actions/Azure DevOps.

**Q: How does Unity Catalog produce data lineage?**
A: Unity Catalog automatically captures **column- and table-level lineage** by observing queries and jobs run through UC-governed compute — recording which upstream tables/columns feed each downstream table, view, notebook, dashboard, or ML model. This is stored centrally and surfaced in the UI and via the lineage REST API, without instrumentation. It underpins impact analysis, auditing, and compliance.

**Q: How do you optimize cost on Databricks?**
A: Use **job/serverless clusters** for pipelines (no idle cost), enable **autoscaling** with sensible min/max, prefer **Photon** (fewer node-hours per query), use **spot/preemptible** workers for fault-tolerant jobs, right-size instance types, set **auto-termination** on interactive clusters, run large batch backfills with `trigger(availableNow=True)`, `OPTIMIZE`/liquid-cluster hot tables to reduce scan, and monitor **DBU** consumption with system tables / cost dashboards.

### Scenario-based

**Q: A dashboard's Databricks SQL queries are slow and expensive on a huge orders table. What do you do?**
A: (1) Ensure the table is **Delta** with statistics; (2) add **Liquid Clustering** (or Z-Order) on the dashboard's common filter/join keys (e.g. `date`, `customer_id`) and run `OPTIMIZE`; (3) build a **Gold** pre-aggregated table so dashboards read summaries, not raw rows; (4) run on a **Photon serverless SQL warehouse** with autoscaling sized to concurrency; (5) enable **result/query caching**; (6) partition by low-cardinality date if appropriate and `VACUUM` stale files.

**Q: You need to ingest a continuous stream of JSON files landing in S3 and keep a deduplicated, quality-checked table. How?**
A: Use **Auto Loader** (`cloudFiles`) to stream files into a **Bronze** Delta table with a checkpoint (exactly-once). Then a **Silver** step using `MERGE`/`dropDuplicates` and quality checks — cleanest as a **DLT** pipeline with `@dlt.expect_or_drop` expectations. Schedule/trigger it via **Workflows** (or DLT continuous mode), and expose the deduplicated Silver table to consumers. Everything governed by Unity Catalog.

**Q: Two teams must share the same data but with different PII access. Design it.**
A: Store one governed copy under **Unity Catalog**. Grant the base table only to a privileged group; expose others through **dynamic views** using `is_account_group_member()` / column masks and **row filters** so PII columns are redacted for non-privileged groups. Use separate **catalogs** (or schemas) for isolation, `GRANT`/`REVOKE` for access, and rely on UC **lineage + audit logs** for compliance. For external partners, use **Delta Sharing** instead of copying data.

---

## Real-World Scenarios

### 1) End-to-end streaming lakehouse: Kafka → Databricks → BI
**Problem.** Clickstream events flow through **Kafka**; the business wants near-real-time dashboards plus a clean historical table for ML, on one governed platform.

**Solution.** A Structured Streaming job (or DLT) reads Kafka into a **Bronze** Delta table (raw payloads + Kafka metadata). A **Silver** step parses JSON, casts types, dedupes on event id via `foreachBatch` + `MERGE`, and applies DLT expectations. A **Gold** step aggregates sessions/funnels for **Databricks SQL** dashboards; the Silver table feeds **MLflow** feature pipelines. **Workflows** orchestrates; **Unity Catalog** governs and provides lineage from Kafka topic through to dashboard.
**Stack:** Kafka, Spark Structured Streaming, Delta Lake, DLT, Databricks SQL, MLflow, Unity Catalog.

### 2) Migrating an on-prem Hadoop/Hive warehouse to the lakehouse
**Problem.** A company runs nightly **Hive on HDFS** ETL with **Sqoop** ingestion and Oozie scheduling; it's slow, hard to govern, and expensive to scale.

**Solution.** Land source extracts in cloud object storage; convert Hive tables to **Delta** (`CONVERT TO DELTA` for existing Parquet). Rewrite HiveQL as Spark SQL/DataFrame transforms in the **medallion** layout. Replace Sqoop with **Auto Loader** / JDBC ingestion and Oozie with **Databricks Workflows** (or Airflow calling Databricks). Register everything in **Unity Catalog** for the governance Hive lacked, and run BI on **Photon SQL warehouses**. Net: elastic compute, ACID, lineage, and open storage.
**Stack:** Hive, HDFS, Sqoop, Spark SQL, Delta Lake, Auto Loader, Workflows, Unity Catalog, Photon.

### 3) Multi-environment CI/CD for a data platform
**Problem.** A data-engineering team deploys pipelines by clicking in the Databricks UI, causing dev/prod drift and no code review.

**Solution.** Model every job, DLT pipeline, and cluster spec in a **Databricks Asset Bundle** (`databricks.yml`) with `dev`/`staging`/`prod` **targets**. Store in Git; a **GitHub Actions** workflow runs `databricks bundle validate` on PRs, then `bundle deploy -t staging` on merge and a gated `-t prod` deploy on release. Notebooks live in **Repos**; secrets in **Databricks Secrets**. Result: reproducible, reviewable, parameterized deployments.
**Stack:** Databricks Asset Bundles, Databricks CLI, GitHub Actions, Workflows, DLT, Unity Catalog.

### 4) dbt + Databricks SQL for governed analytics engineering
**Problem.** Analysts want to build modular, tested SQL transformations on top of raw lakehouse tables with software-engineering discipline.

**Solution.** Use **dbt** with the `dbt-databricks` adapter pointed at a **serverless SQL warehouse**. dbt models materialize as Delta tables in **Gold** schemas; dbt tests enforce data quality; docs/lineage complement Unity Catalog's. **Airflow** (or Workflows) triggers `dbt run` after the Spark/DLT Silver layer completes. BI tools (Power BI/Tableau) read the Gold marts. This splits responsibilities cleanly: Spark/DLT for heavy ingest+cleaning, dbt for analytics-engineering SQL.
**Stack:** dbt, Databricks SQL, Delta Lake, Airflow, Power BI, Unity Catalog.

---

## Cheat Sheet

**Namespace:** `catalog.schema.table` (Unity Catalog 3-level). Metastore = 1 per region.

**Cluster choice:** interactive dev → all-purpose · scheduled prod → job/serverless · BI SQL → SQL warehouse (Photon).

**Ingest:** `spark.readStream.format("cloudFiles")` = Auto Loader (incremental, exactly-once). `trigger(availableNow=True)` = process backlog then stop.

**Delta essentials:**
```
MERGE INTO t USING s ON t.k=s.k WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
SELECT ... VERSION AS OF n | TIMESTAMP AS OF 'ts';   -- time travel
OPTIMIZE t ZORDER BY (col);   CLUSTER BY (col);      -- data skipping / liquid clustering
VACUUM t RETAIN 168 HOURS;                            -- purge old files
DESCRIBE HISTORY t;   RESTORE t VERSION AS OF n;
```

**Layers:** Bronze (raw) → Silver (clean/dedupe) → Gold (aggregates).

**DLT:** `@dlt.table`, `@dlt.expect_or_drop("rule","cond")`, `dlt.read_stream("upstream")`.

**Governance:** `GRANT SELECT ON TABLE c.s.t TO \`group\``; dynamic views + `is_account_group_member()` for row/column security; UC gives lineage + audit + Delta Sharing.

**Deploy as code:** `databricks bundle validate | deploy -t prod | run <job>`.

**ML:** `mlflow.start_run()`, `log_model(..., registered_model_name="cat.schema.model")`, registry `databricks-uc`.

**Databricks vs alternatives:**
| | **Databricks** | **AWS EMR** | **Snowflake** |
|---|---|---|---|
| Core | Managed lakehouse (Spark+Delta+ML+SQL) | Managed Hadoop/Spark clusters | Cloud data warehouse |
| Storage | Open Delta/Parquet on your object store | Your files on S3/HDFS | Proprietary managed format |
| Best at | Unified ETL + streaming + ML + BI | Cheap raw Spark/Hadoop, full control | SQL BI, ease of use, concurrency |
| Governance | Unity Catalog (lineage, ACLs) | Bring-your-own (Lake Formation) | Built-in RBAC |
| ML | First-class (MLflow, notebooks) | DIY | Limited (Snowpark ML growing) |
| Ops burden | Low (managed) | High (you manage clusters) | Lowest (fully managed) |
| Openness | Open formats, no lock-in | Fully open, self-managed | More proprietary/locked-in |
| Pick when | One platform for DE+ML+BI on open data | Cost-driven raw big-data control | Pure SQL warehouse, minimal ops |
