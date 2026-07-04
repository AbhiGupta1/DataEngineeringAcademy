# 🧩 Applied Playbook — Putting the Stack to Work

How the eight engines combine into real data platforms, plus battle-tested patterns you can defend
in an interview or ship to production. (This is the markdown mirror of the 🧩 tab in the app.)

---

## 🗺️ How the eight engines fit together

Think in **layers**, not tools.

```
  SOURCES            INGEST            STORE            PROCESS           SERVE / ORCHESTRATE
  ┌─────────┐      ┌─────────┐      ┌─────────┐      ┌──────────┐      ┌──────────────────┐
  │ RDBMS   │──────▶ Sqoop   │──────▶         │      │ MapReduce│      │ Hive  (SQL/BI)   │
  │ (MySQL) │      │ (batch) │      │  HDFS   │──────▶ (legacy) │──────▶ HBase (random R/W)│
  ├─────────┤      ├─────────┤      │ (blocks │      ├──────────┤      ├──────────────────┤
  │ Apps /  │──────▶ Kafka   │──────▶  + repl)│──────▶  Spark   │──────▶ Data marts / ML   │
  │ logs    │      │(stream) │      │  YARN   │      │(compute) │      └──────────────────┘
  └─────────┘      └─────────┘      └─────────┘      └──────────┘               ▲
                        ┌───────────────  Airflow orchestrates the whole DAG ────┘
```

- **Storage:** HDFS (blocks, replication, YARN scheduling)
- **Ingestion:** Sqoop (bulk RDBMS→lake batch), Kafka (real-time event streams)
- **Compute:** MapReduce (the original paradigm) → Spark (in-memory DAG engine)
- **Access:** Hive (SQL analytics over files), HBase (low-latency random key lookups)
- **Orchestration:** Airflow (scheduled, retriable, observable DAGs)

---

## 🏗️ Reference pipeline 1 — Nightly batch lakehouse

```
Airflow DAG (daily @ 02:00)
 ├─ 1. Sqoop incremental import   orders (--incremental lastmodified --check-column updated_at)
 │       MySQL ──▶ /raw/orders/dt=YYYY-MM-DD   (Parquet, snappy)
 ├─ 2. Spark transform            dedupe, SCD-2 merge, enrich, data-quality asserts
 │       /raw ──▶ /curated/fact_orders  (partitioned by order_date)
 ├─ 3. Hive DDL                   MSCK REPAIR TABLE / ALTER TABLE ADD PARTITION
 ├─ 4. DQ gate                    row-count + null-rate checks; fail DAG if breached
 └─ 5. Notify                     Slack/email on success or SLA miss
```
**Stack:** Sqoop · Spark · Hive · HDFS · Airflow

---

## ⚡ Reference pipeline 2 — Real-time streaming (Kappa)

```
Producers ──▶ Kafka topic (partitioned by user_id, retention 7d)
                 ▼
Spark Structured Streaming   readStream.format("kafka")
   ├─ parse + validate (quarantine bad records to a dead-letter topic)
   ├─ windowed aggregations (5-min tumbling, watermark for late data)
   ├─ upsert hot state ──▶ HBase   (row key = reverse-ts + user_id)
   └─ append raw+curated ──▶ HDFS/Delta   (exactly-once via checkpoint + idempotent sink)
Serving: HBase for point reads, Hive/Spark SQL for analytics.
```
**Stack:** Kafka · Spark Streaming · HBase · HDFS

---

## 🧭 Which tool when — decision matrix

| Need | Reach for |
|------|-----------|
| Bulk-move a whole SQL table into the lake | **Sqoop** (or Spark JDBC) |
| Continuous events, sub-second, replayable | **Kafka** |
| Ad-hoc SQL / BI over huge files | **Hive** (or Spark SQL) |
| Millisecond random read/write by key | **HBase** |
| Complex multi-stage transforms, ML, iterative jobs | **Spark** |
| Schedule, retry, backfill, monitor pipelines | **Airflow** |
| Understand the paradigm behind it all | **MapReduce** (learn it, don't build on it) |

---

## 🚀 Performance patterns that transfer across the stack

- **Partition by what you filter on** (Hive partitions, Kafka keys, Spark `partitionBy`, HBase row-key prefix).
- **Beat the small-files problem** — compact to ~128 MB+ files.
- **Columnar + compression** (Parquet/ORC + snappy/zstd) for analytical data.
- **Broadcast the small side** of a join in Spark; map-side/bucket-map joins in Hive.
- **Avoid skew** — salt hot keys (Spark joins, HBase row keys, Kafka partitions).
- **Push work down** — predicate/column pushdown; filter before shuffle.
- **Idempotency** — every task must be safe to re-run after failure.

---

## ❌ Anti-patterns

- `collect()` on a large Spark DataFrame → driver OOM.
- Millions of tiny files in HDFS → NameNode heap exhaustion.
- Monotonic HBase row keys → region hotspotting.
- Too many Sqoop mappers with no split column → duplicate/uneven splits.
- Big data through Airflow XCom → pass pointers, not payloads.
- Reusing a Spark DataFrame without caching → full lineage recomputation.
- Treating Kafka as the system of record → it's a buffer; land data in the lake.

---

## ☁️ On-prem → cloud / modern equivalents

| On-prem | Modern / managed |
|---------|------------------|
| HDFS | S3 / ADLS / GCS |
| MapReduce | Spark, Glue, Dataproc, EMR, Databricks |
| Hive | Spark SQL, Trino/Presto, BigQuery, Snowflake, Athena |
| Hive Metastore | Glue Catalog, Unity Catalog |
| HBase | Bigtable, DynamoDB, Cassandra |
| Sqoop *(retired)* | Spark JDBC, Fivetran, AWS DMS, Airbyte, NiFi |
| Kafka | Confluent Cloud, MSK, Kinesis, Pub/Sub |
| Airflow | MWAA, Cloud Composer, Astronomer, Dagster/Prefect |
| File formats | Delta Lake, Apache Iceberg, Hudi (ACID on the lake) |

---

## 🎓 Suggested study path

1. **Hadoop** → 2. **MapReduce** → 3. **Hive** → 4. **Sqoop** → 5. **HBase** → 6. **Kafka** → 7. **Spark** → 8. **Airflow**

Work each topic's *Learn → Flashcards → Quiz → Q&A → Scenarios*, then trace a full pipeline end to end from memory.

---

## ✅ Interview / on-the-job readiness checklist

- [ ] Draw the HDFS write path; explain replication + rack awareness.
- [ ] Explain narrow vs wide transformations and what triggers a Spark shuffle.
- [ ] Design an HBase row key for an access pattern without hotspotting.
- [ ] Choose a Kafka delivery semantic and justify it.
- [ ] Partition + bucket a Hive table; explain partition pruning.
- [ ] Write an idempotent, retriable Airflow DAG with an SLA and a DQ gate.
- [ ] Diagnose data skew and give three mitigations.
- [ ] Right-size mappers/executors/partitions for a given data volume.
