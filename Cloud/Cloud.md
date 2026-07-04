# Cloud Data Engineering Fundamentals (AWS-centric) — Complete Study Guide

## Overview

**Cloud data engineering** is the practice of building data platforms on managed cloud services instead of self-hosted clusters. The defining shift from the on-prem Hadoop world is the **decoupling of storage and compute**. On-prem HDFS binds storage to the machines that also run compute (data locality); the cloud breaks that bond — data lives in **object storage (S3)**, and stateless, elastic compute engines (EMR, Athena, Glue, Redshift Spectrum) read it on demand and shut down when idle.

**The problem it solves:** On-prem Hadoop forces you to size a cluster for peak load, run it 24/7, co-locate storage and compute, and manually manage HA, patching, and capacity. You pay for idle hardware and scale in slow, capital-intensive steps. The cloud turns that into **pay-per-use, independently scalable, managed services** — spin up 200 Spark executors for a 20-minute job, then pay nothing.

**Where it sits in a modern platform:** S3 is the **data lake** at the center. Everything orbits it — ingestion (Kinesis/Firehose, DMS, Glue), catalog + governance (Glue Data Catalog, Lake Formation), transformation (Glue/EMR Spark, dbt-on-Athena/Redshift), query (Athena, Redshift Spectrum, Trino), and orchestration (Step Functions, MWAA/Airflow). This is the **lakehouse** pattern: cheap open-format storage (Parquet + Iceberg/Delta/Hudi) with warehouse-grade SQL on top.

**On-prem → cloud mapping (the mental model):**

| On-prem Hadoop | AWS | Role |
|---|---|---|
| HDFS | **S3** | Durable, infinite storage layer |
| YARN | EMR YARN / EKS / Glue / Lambda | Resource scheduling / compute |
| MapReduce / Spark | **EMR**, **Glue Spark** | Distributed processing |
| Hive Metastore | **Glue Data Catalog** | Table/schema metadata |
| Hive / Impala | **Athena** (Trino/Presto) | Serverless SQL over lake |
| HBase | DynamoDB / EMR HBase | NoSQL key-value |
| Kafka | **Kinesis** / **MSK** | Streaming ingest |
| Oozie / Airflow | **Step Functions** / **MWAA** | Orchestration |
| Sqoop | **AWS DMS** / Glue JDBC | RDBMS ingest |
| Ranger / Sentry | **Lake Formation** + IAM | Governance / access control |
| Data warehouse (Teradata) | **Redshift** | MPP analytical warehouse |

**When to use / avoid:** Use cloud data engineering for elastic, bursty, or unpredictable workloads, when you want to avoid managing infrastructure, and when you can adopt open columnar formats. Be careful when: workloads are steady-state 24/7 at massive scale (reserved on-prem may be cheaper), data egress or compliance/residency constraints dominate, or query patterns cause runaway serverless scan costs (unpartitioned Athena over a huge lake).

---

## Core Concepts

### Storage / compute separation
The keystone idea. Data persists in S3 (11 nines of durability, effectively infinite). Compute is ephemeral and horizontally scalable. Multiple engines read the **same** files simultaneously — Athena, Redshift Spectrum, EMR Spark, and a Glue job can all query one Parquet dataset without copying it.

### The three ingestion/processing paradigms

| Paradigm | AWS services | When |
|---|---|---|
| **Batch** | Glue, EMR, Athena CTAS | Scheduled, large volume, cost-optimized |
| **Streaming** | Kinesis, MSK, Flink, Lambda | Sub-second to seconds latency |
| **Event-driven** | S3 events → Lambda / Step Functions | Reactive, per-file, glue logic |

### Serverless vs. managed-cluster spectrum
- **Fully serverless:** Athena, Glue, Lambda, Kinesis Firehose, Redshift Serverless — no instances to size, pay per query/DPU-hour/GB.
- **Managed cluster:** EMR, MSK, provisioned Redshift — you pick instance types but AWS handles provisioning/patching/HA.

### Open table formats (the lakehouse layer)
Raw Parquet files can't do ACID updates/deletes or time travel. **Apache Iceberg** (AWS's strategic bet, natively supported across Athena, Glue, EMR, Redshift), **Delta Lake**, and **Apache Hudi** add transactions, schema evolution, `MERGE`/upserts, and snapshots on top of S3 Parquet.

### Cost model literacy
You stop paying for servers and start paying for **primitives**: GB stored per month × storage class, GB scanned per query (Athena), DPU-hours (Glue), instance-seconds (EMR/Lambda), and data transfer. Good engineering = making each primitive smaller (partition pruning, columnar formats, compression, lifecycle tiering, spot instances).

---

## Architecture

A canonical AWS lakehouse:

```
                         ┌─────────────────────────────────────┐
   SOURCES               │            INGESTION                 │
 ┌──────────┐   CDC      │  AWS DMS ──┐                          │
 │ RDBMS    │───────────▶│            │                          │
 └──────────┘            │  Kinesis ──┤  Firehose ──▶ buffers    │
 ┌──────────┐  events    │  Streams   │  (batch to Parquet)      │
 │ Apps/IoT │───────────▶│            │                          │
 └──────────┘            │  Glue JDBC ┘                          │
 ┌──────────┐  files     └──────────────────┬───────────────────┘
 │ SaaS/FTP │──────────────────────────────▶│
 └──────────┘                                ▼
                         ┌──────────────────────────────────────────────┐
                         │             S3 DATA LAKE (Parquet/Iceberg)    │
                         │  s3://lake/  raw/  →  clean/  →  curated/      │
                         │  (bronze)       (silver)      (gold)          │
                         └───────┬───────────────┬───────────────┬───────┘
                                 │               │               │
          ┌──────────────────────┴───┐   ┌───────┴───────┐  ┌────┴─────────┐
          │  Glue Data Catalog        │   │  TRANSFORM    │  │  QUERY       │
          │  (schema, partitions)     │   │  Glue Spark   │  │  Athena      │
          │  + Lake Formation (govern)│   │  EMR Spark    │  │  Redshift    │
          └───────────────────────────┘   │  dbt          │  │  Spectrum    │
                                           └───────────────┘  └──────────────┘
              ORCHESTRATION: Step Functions / MWAA (Airflow)
              EVENT GLUE:    S3 event ──▶ Lambda ──▶ trigger job
              SECURITY:      IAM (roles/policies) everywhere; least privilege
```

**How components interact:**
1. Data lands in S3 `raw/` via Firehose, DMS, or Glue jobs.
2. A **Glue crawler** (or explicit DDL) registers tables + partitions in the **Glue Data Catalog** — the shared metastore every engine uses.
3. **Lake Formation** layers table/column/row-level permissions on top of the catalog.
4. **Glue/EMR Spark** jobs transform raw → clean → curated (medallion), writing partitioned Parquet/Iceberg.
5. **Athena** (ad-hoc SQL) and **Redshift/Spectrum** (BI, joins with warehouse dims) query the curated zone.
6. **Step Functions** or **MWAA** orchestrate the DAG; **S3 events → Lambda** handle reactive/per-file work.

---

## Hands-on / Code

### S3: buckets, partitioning, storage classes, lifecycle

```bash
# Create a bucket and lay out a partitioned (Hive-style) prefix structure
aws s3 mb s3://acme-datalake-prod --region us-east-1

# Hive-style partitioning: key=value in the prefix path enables partition pruning
aws s3 cp events.parquet \
  s3://acme-datalake-prod/curated/events/dt=2025-07-04/hr=09/part-000.parquet

# Move to Intelligent-Tiering / list storage classes
aws s3 cp big.parquet s3://acme-datalake-prod/raw/ --storage-class INTELLIGENT_TIERING
```

```json
// S3 lifecycle policy: tier cold data down, expire raw after 1 year
// aws s3api put-bucket-lifecycle-configuration --bucket acme-datalake-prod --lifecycle-configuration file://lc.json
{
  "Rules": [{
    "ID": "tier-and-expire-raw",
    "Filter": { "Prefix": "raw/" },
    "Status": "Enabled",
    "Transitions": [
      { "Days": 30,  "StorageClass": "STANDARD_IA" },
      { "Days": 90,  "StorageClass": "GLACIER_IR" },
      { "Days": 180, "StorageClass": "DEEP_ARCHIVE" }
    ],
    "Expiration": { "Days": 365 }
  }]
}
```

### IAM: least-privilege role for a Glue job

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Sid": "ReadRawWriteCurated", "Effect": "Allow",
      "Action": ["s3:GetObject","s3:PutObject","s3:ListBucket"],
      "Resource": [
        "arn:aws:s3:::acme-datalake-prod",
        "arn:aws:s3:::acme-datalake-prod/raw/*",
        "arn:aws:s3:::acme-datalake-prod/curated/*"
      ]
    },
    { "Sid": "GlueCatalog", "Effect": "Allow",
      "Action": ["glue:GetTable","glue:GetPartitions","glue:CreatePartition"],
      "Resource": "*"
    }
  ]
}
```

### Athena: partitioned external table + partition-pruned query (CTAS)

```sql
-- Create an external table over S3 Parquet with Hive partitioning
CREATE EXTERNAL TABLE events (
  user_id STRING, action STRING, amount DOUBLE
)
PARTITIONED BY (dt STRING, hr STRING)
STORED AS PARQUET
LOCATION 's3://acme-datalake-prod/curated/events/';

MSCK REPAIR TABLE events;          -- discover partitions (or use partition projection)

-- Pruned: only scans dt=2025-07-04 partitions → tiny scan cost
SELECT action, SUM(amount)
FROM events
WHERE dt = '2025-07-04'
GROUP BY action;

-- CTAS: materialize a partitioned, Snappy-Parquet curated table in one statement
CREATE TABLE curated_daily
WITH (format='PARQUET', partitioned_by=ARRAY['dt'],
      external_location='s3://acme-datalake-prod/gold/daily/')
AS SELECT * FROM events WHERE dt >= '2025-07-01';
```

### Glue: PySpark ETL job (bookmarks + Data Catalog)

```python
import sys
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
gc = GlueContext(SparkContext.getOrCreate())
job = Job(gc); job.init(args["JOB_NAME"], args)

# Read from the Glue Data Catalog; bookmarks skip already-processed files
dyf = gc.create_dynamic_frame.from_catalog(
    database="raw", table_name="events", transformation_ctx="src")

df = dyf.toDF().filter("amount > 0").repartition("dt")

# Write partitioned Parquet back to the lake
df.write.mode("append").partitionBy("dt").parquet(
    "s3://acme-datalake-prod/curated/events/")
job.commit()
```

### EMR: transient Spark cluster with spot task nodes

```bash
aws emr create-cluster --name "etl-transient" --release-label emr-7.1.0 \
  --applications Name=Spark \
  --instance-groups \
    InstanceGroupType=MASTER,InstanceCount=1,InstanceType=m6g.xlarge \
    InstanceGroupType=CORE,InstanceCount=2,InstanceType=m6g.xlarge \
    InstanceGroupType=TASK,InstanceCount=8,InstanceType=m6g.2xlarge,BidPrice=OnDemandPrice \
  --use-default-roles --auto-terminate \
  --steps Type=Spark,Name=job,Args=[--deploy-mode,cluster,s3://acme-code/etl.py]
```

### Kinesis + Firehose → S3

```bash
# Put a record onto a Data Stream
aws kinesis put-record --stream-name clickstream \
  --partition-key user-42 --data "$(echo '{"u":42,"a":"click"}' | base64)"

# Firehose auto-buffers and delivers to S3 as Parquet (no code) — configured once:
# buffer 128 MB / 60s, convert JSON→Parquet via Glue schema, partition by !{timestamp:yyyy/MM/dd}
```

### Lambda: event-driven ETL trigger

```python
import boto3, urllib.parse
glue = boto3.client("glue")

def handler(event, _ctx):
    for rec in event["Records"]:                       # S3 ObjectCreated
        key = urllib.parse.unquote_plus(rec["s3"]["object"]["key"])
        glue.start_job_run(JobName="process-file",
                           Arguments={"--input_key": key})
    return {"started": len(event["Records"])}
```

### Step Functions: orchestrate crawler → Glue job → Athena

```json
{
  "StartAt": "Crawl",
  "States": {
    "Crawl":   { "Type": "Task", "Resource": "arn:aws:states:::aws-sdk:glue:startCrawler",
                 "Parameters": { "Name": "raw-crawler" }, "Next": "Transform" },
    "Transform": { "Type": "Task", "Resource": "arn:aws:states:::glue:startJobRun.sync",
                 "Parameters": { "JobName": "process-file" }, "Next": "Publish" },
    "Publish": { "Type": "Task", "Resource": "arn:aws:states:::athena:startQueryExecution.sync",
                 "Parameters": { "QueryString": "INSERT INTO gold ...",
                                 "WorkGroup": "primary" }, "End": true }
  }
}
```

### Redshift Spectrum: join warehouse with the lake

```sql
-- External schema backed by the Glue Data Catalog
CREATE EXTERNAL SCHEMA spectrum FROM DATA CATALOG
  DATABASE 'curated' IAM_ROLE 'arn:aws:iam::123:role/redshift-spectrum';

-- Join a local (fast, in-warehouse) dim to cold S3 fact data
SELECT d.region, SUM(f.amount)
FROM spectrum.events f            -- lives in S3, scanned via Spectrum
JOIN dim_users d USING (user_id)  -- lives in Redshift
WHERE f.dt >= '2025-01-01'
GROUP BY d.region;
```

---

## Q&A

### Basic

**Q: What replaces HDFS in the cloud, and why is that a big deal?**
A: **Amazon S3** (object storage). It's a big deal because it **decouples storage from compute**. In HDFS, storage and compute live on the same nodes (data locality); you scale them together and pay for a running cluster. S3 gives durable (11 nines), effectively infinite storage that any number of ephemeral compute engines can read independently. You scale compute up for a job and down to zero after — you only pay for storage while idle.

**Q: What is an S3 bucket vs. a prefix?**
A: A **bucket** is the top-level, globally-unique namespace/container. A **prefix** is the string path before the object name (e.g., `curated/events/dt=2025-07-04/`). S3 is flat key-value — "folders" are an illusion created by `/` in keys. Prefixes are how you organize a data lake and, in Hive-style form (`key=value`), how engines do **partition pruning**.

**Q: What is the Glue Data Catalog?**
A: A managed, Hive-Metastore-compatible metadata store: databases, tables, schemas, partitions, and file locations. It's the **shared metastore** — Athena, Redshift Spectrum, EMR, and Glue all read the same table definitions from it, so one dataset is queryable by every engine without redefinition.

**Q: What is Athena?**
A: A **serverless SQL query engine** (Trino/Presto under the hood) that runs standard SQL directly over files in S3, using the Glue Catalog for schema. No infrastructure to manage; you pay **per TB scanned**. Ideal for ad-hoc analytics and lightweight ETL (CTAS/INSERT) over the lake.

### Intermediate

**Q: Explain S3 storage classes and when to use each.**
A: <b>Standard</b> — hot, frequently accessed. <b>Intelligent-Tiering</b> — unknown/variable access; AWS auto-moves objects between tiers (safe default for lakes). <b>Standard-IA / One Zone-IA</b> — infrequent access, lower storage cost + retrieval fee. <b>Glacier Instant Retrieval</b> — archive with ms access. <b>Glacier Flexible / Deep Archive</b> — cheapest, minutes-to-hours retrieval, for compliance/backup. You move data across these automatically with **lifecycle policies**.

**Q: Kinesis Data Streams vs. Firehose vs. Kafka/MSK — how do you choose?**
A: <b>Kinesis Data Streams</b>: low-latency, ordered per-shard, replayable, you write consumer code (KCL/Lambda/Flink); throughput scales by shards. <b>Firehose</b>: fully-managed, near-real-time **delivery** (to S3/Redshift/OpenSearch) with buffering, format conversion, and no consumer code — but not replayable and ~60s latency. <b>Kafka/MSK</b>: richest ecosystem, longest retention, partition-level ordering, best when you already have Kafka tooling or need multi-consumer replay at scale; MSK is AWS-managed Kafka. Rule of thumb: Firehose to just **land** streaming data in S3; Streams/MSK when you need replay, ordering, and multiple independent consumers.

**Q: What is a Glue crawler and when should you avoid it?**
A: A crawler scans S3 paths, **infers schema**, and creates/updates catalog tables + partitions automatically. Avoid it when schema is stable and known — running a crawler on every load is slow and costs money. Prefer explicit DDL plus **partition projection** (Athena) or `ALTER TABLE ADD PARTITION` in the job, which is faster and deterministic.

**Q: How does partitioning cut cost, and how can it backfire?**
A: Partitioning by a column used in `WHERE` filters (e.g., `dt`) lets engines **prune** — skip files that can't match — so Athena scans (and bills) far less. Backfire: **over-partitioning** (e.g., by high-cardinality `user_id`) creates millions of tiny files → huge metadata overhead, slow listing, and the small-files problem. Aim for partition columns that are low-cardinality, filter-frequently, and yield files of ~128 MB–1 GB.

**Q: Redshift vs. Athena — when each?**
A: <b>Athena</b>: serverless, pay-per-scan, best for ad-hoc and infrequent queries directly on the lake — zero standing cost. <b>Redshift</b>: provisioned/serverless MPP warehouse with sorted, distributed, compressed columnar storage, materialized views, and workload management — best for **high-concurrency BI, complex joins, and repeated dashboards**. Use **Redshift Spectrum** to query cold S3 data from Redshift and join it with hot warehouse tables.

### Advanced

**Q: How do IAM roles enable secure, credential-less access between services?**
A: Instead of embedding access keys, you attach an **IAM role** to a service (Glue job, EMR cluster, Lambda, EC2). AWS's `sts:AssumeRole` issues **temporary, auto-rotated credentials** to that service, scoped by the role's policy. This is the backbone of least privilege: the Glue role can read `raw/` and write `curated/` and nothing else. Cross-account access uses role trust policies + `AssumeRole`. No long-lived secrets anywhere.

**Q: What does Lake Formation add over plain IAM/S3 policies?**
A: **Fine-grained, catalog-centric governance**: table-, column-, and row-level (and cell-level via data filters) permissions managed centrally, plus **tag-based access control (LF-Tags)** so you grant by classification instead of per-resource. It replaces sprawling S3 bucket policies with `GRANT SELECT ON db.table (col_a, col_b) TO principal`-style control that Athena, Redshift Spectrum, EMR, and Glue all enforce consistently. It also handles cross-account data sharing and centralized audit.

**Q: What is the small-files problem in the cloud and how do you fix it?**
A: Thousands of tiny files (common from streaming/Firehose or over-partitioning) make engines spend more time opening files and listing S3 than reading data — and inflate metadata/request costs. Fixes: **compaction** jobs (Glue/EMR reads many small files, `repartition`/`coalesce`, writes larger ones), tune Firehose buffer size, use **Iceberg/Hudi/Delta** which manage compaction and provide a manifest instead of listing S3, and target ~128 MB–1 GB Parquet files.

**Q: How does the lakehouse (Iceberg on S3) give you warehouse features on a data lake?**
A: **Apache Iceberg** adds a metadata layer (manifests + snapshots) over Parquet in S3, providing **ACID transactions, `MERGE`/upserts/deletes, schema & partition evolution, time travel, and hidden partitioning**. AWS supports it natively across Athena, Glue, EMR, and Redshift. You get warehouse semantics (updates, CDC merges, rollbacks) directly on cheap object storage, and every engine reads the same tables — the core lakehouse promise.

### Scenario-based

**Q: Athena queries got slow and expensive after 6 months. Diagnose.**
A: Almost always **scan volume**. Check: (1) Is data **partitioned** on the filter columns and are queries actually pruning? Add partitions / partition projection. (2) Is it **columnar** (Parquet/ORC) and **compressed** (Snappy/Zstd), or raw JSON/CSV (which forces full-row scans)? Convert via CTAS. (3) `SELECT *` on wide tables — select only needed columns so Athena reads fewer column chunks. (4) **Small files** — compact them. (5) Consider **Iceberg** for automatic file management. Verify improvement via the "data scanned" metric in query stats.

**Q: You need to migrate an on-prem Hadoop + Hive workload to AWS with minimal rewrite. Plan?**
A: (1) **Lift storage** — copy HDFS data to S3 (DistCp / DataSync). (2) **Metastore** → point to or migrate Hive Metastore into the **Glue Data Catalog**. (3) **Compute** → run existing Spark/Hive on **EMR** (near drop-in), using **transient clusters with spot** for batch to slash cost. (4) **Orchestration** → move Oozie/Airflow DAGs to **MWAA** or Step Functions. (5) **Sqoop → DMS** for ongoing RDBMS ingest. (6) Modernize incrementally: replace some Hive-on-EMR with **Athena** for ad-hoc, convert to Parquet+Iceberg, and adopt Lake Formation for governance. This preserves code first, then optimizes.

---

## Real-World Scenarios

### 1. Real-time clickstream lakehouse
**Problem:** Ingest 50k events/sec of clickstream, land it queryable in the lake within a minute, and expose it to both ad-hoc SQL and a BI dashboard — without running a 24/7 cluster.
**Solution:** App → **Kinesis Data Streams** (sharded, replayable) → **Firehose** buffers and converts JSON→**Parquet**, partitioning by `dt/hr`, delivering to `s3://lake/raw/clicks/`. A **Glue crawler** (or partition projection) registers partitions in the **Data Catalog**. **Athena** serves ad-hoc analysts (pay-per-scan, pruned by `dt`). A nightly **Glue Spark** job compacts/aggregates raw → `curated/` gold tables as **Iceberg**, which **Redshift Spectrum** joins with warehouse dimension tables for the executive dashboard. **Step Functions** orchestrates the nightly compaction; **CloudWatch** alarms on Firehose delivery failures.
**Stack:** Kinesis, Firehose, S3, Glue, Athena, Redshift Spectrum, Iceberg, Step Functions

### 2. CDC from operational Postgres into the lakehouse
**Problem:** Keep an analytical copy of a transactional Postgres database fresh (inserts/updates/deletes) without hammering the source.
**Solution:** **AWS DMS** with CDC reads the Postgres WAL and streams change records to `s3://lake/raw/cdc/orders/` as Parquet. A **Glue Spark** job (or EMR) runs an **Iceberg `MERGE INTO`** to upsert changes into the `curated/orders` table — applying deletes and updates so the lake mirrors source state. **Glue bookmarks** ensure only new CDC files are processed. **Athena/Redshift** query the always-current curated table; **time travel** on Iceberg lets analysts reproduce yesterday's snapshot. **Lake Formation** restricts PII columns to authorized roles.
**Stack:** AWS DMS, S3, Glue Spark, Apache Iceberg, Lake Formation, Athena

### 3. Cost-optimized nightly batch (spot + tiering)
**Problem:** A heavy nightly Spark aggregation over 5 TB is blowing the budget on an always-on cluster.
**Solution:** Replace the persistent cluster with a **transient EMR cluster** launched by **Step Functions** (or MWAA): CORE nodes on-demand for stability, **TASK nodes on Spot** (60–90% cheaper) with `--auto-terminate` so you pay only for the ~40-minute run. Read/write **partitioned Parquet+Snappy** so Spark prunes and shuffles less. Move source raw data older than 30 days to **S3 Standard-IA / Glacier IR** via a **lifecycle policy**. Result: idle cost → $0, compute cost cut ~70% via spot, storage cost cut via tiering, and scan cost cut via partitioning.
**Stack:** EMR (spot), Step Functions, S3 lifecycle, Spark, Parquet

### 4. Event-driven per-file processing
**Problem:** Partners drop files into S3 at random times; each must be validated, transformed, and cataloged immediately — polling is wasteful.
**Solution:** **S3 `ObjectCreated` event** → **Lambda** validates the file (schema/size) and either processes small files inline or calls `glue.start_job_run` for large ones. The **Glue** job writes normalized Parquet to `curated/` and `ALTER TABLE ADD PARTITION` in the **Data Catalog**. On failure, the event goes to an **SQS dead-letter queue** for retry/alerting. No cluster, no polling — pure pay-per-invocation. **Step Functions** wraps multi-file batches needing ordered steps and error handling.
**Stack:** S3 events, Lambda, Glue, SQS DLQ, Step Functions, Glue Data Catalog

---

## Cheat Sheet

**Mapping:** HDFS→S3 · YARN→EMR/Glue/Lambda · Hive Metastore→Glue Catalog · Hive→Athena · Oozie→Step Functions/MWAA · Sqoop→DMS · Ranger→Lake Formation · Kafka→Kinesis/MSK · Teradata→Redshift

**S3:** bucket = global namespace · prefix `key=value/` = Hive partition · classes: Standard→IA→Glacier IR→Deep Archive · lifecycle rules auto-tier/expire · 11 nines durability

**Athena cost levers:** partition + prune · Parquet/ORC + Snappy/Zstd · avoid `SELECT *` · compact small files · Iceberg · pay per TB scanned

**Glue:** Data Catalog (metastore) · crawlers (schema infer) · Spark ETL (DPU-hours) · bookmarks (incremental) · Glue Studio (visual)

**EMR:** managed Spark/Hadoop · transient + `--auto-terminate` · Spot task nodes for cheap batch · Graviton (m6g) for price/perf

**IAM:** users vs. roles (roles = temp creds via STS, no secrets) · least privilege · scope S3 ARNs tightly · service roles for Glue/EMR/Lambda

**Streaming:** Firehose = managed land-to-S3 (no replay, ~60s) · Streams = replayable, sharded · MSK = managed Kafka

**Orchestration:** Step Functions (serverless state machine, `.sync` waits) · MWAA (managed Airflow)

**Lakehouse:** Iceberg (AWS default) / Delta / Hudi → ACID, MERGE, time travel, schema evolution on S3 Parquet

**Redshift:** MPP warehouse · Spectrum = query S3 + join warehouse · distkey/sortkey for perf

**Governance:** Lake Formation = table/column/row perms + LF-Tags across Athena/Redshift/EMR/Glue

**Other clouds — GCP:** GCS (=S3) · BigQuery (serverless warehouse, = Athena+Redshift) · Dataflow (Apache Beam, = Glue/streaming) · Dataproc (= EMR) · Pub/Sub (= Kinesis).
**Azure:** ADLS Gen2 (=S3) · Synapse Analytics (= Redshift/Athena) · Data Factory (= Glue/Step Functions) · Databricks/HDInsight (= EMR) · Event Hubs (= Kinesis).

**Cost mantra:** decouple storage/compute · pay-per-use · spot for batch · tier cold storage · partition + columnar + compress to cut scan.
