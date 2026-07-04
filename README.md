# 🧠 Big Data Academy — Data Engineering (On-Prem → Cloud)

An interactive, **100% offline** learning system. It started from this PDF library (the on-prem
Hadoop ecosystem) and now spans **25 topics** across the modern data-engineering stack — each taught
with concept notes, flashcards, quizzes, leveled Q&A, and multi-tool real-world scenarios.

> **670 Q&A · 375 quiz questions · 515 flashcards · 313 concept cards · 500 leveled scenarios.**

## ▶️ Start here

Open the app in any browser:

```
_Academy/index.html
```

No server, no internet, no build step. Your progress is saved locally in the browser.

## 📚 What's inside

**Foundations — on-prem Hadoop ecosystem**

| Topic | Study note | What it teaches |
|-------|-----------|-----------------|
| 🐘 Hadoop | [Hadoop/Hadoop.md](Hadoop/Hadoop.md) | HDFS storage + YARN scheduling foundation |
| 🗺️ MapReduce | [Mapreduce/Mapreduce.md](Mapreduce/Mapreduce.md) | The original distributed-compute paradigm |
| 🐝 Hive | [Hive/Hive.md](Hive/Hive.md) | SQL warehouse over files; partitioning & formats |
| 🔁 Sqoop | [Sqoop/Sqoop.md](Sqoop/Sqoop.md) | Bulk RDBMS ⇄ Hadoop transfer |
| 🗄️ HBase | [Hbase/Hbase.md](Hbase/Hbase.md) | Low-latency NoSQL wide-column store |
| 🪵 Kafka | [Kafka/Kafka.md](Kafka/Kafka.md) | Real-time event streaming platform |
| ⚡ Spark | [Spark/Spark.md](Spark/Spark.md) | The unifying in-memory compute engine |
| 🌀 Airflow | [Airflow/Airflow.md](Airflow/Airflow.md) | Orchestration of the whole pipeline |

**Modern data engineering — added to keep the stack current**

| Topic | Study note | What it teaches |
|-------|-----------|-----------------|
| 🧮 Advanced SQL | [SQL/SQL.md](SQL/SQL.md) | Windows, CTEs, optimization — the daily language |
| 🐍 Python for DE | [Python/Python.md](Python/Python.md) | pandas/PySpark/Polars, robust idempotent ETL |
| 📐 Data Modeling | [DataModeling/DataModeling.md](DataModeling/DataModeling.md) | Kimball, star schemas, SCDs, the bus matrix |
| 🔺 Delta Lake | [DeltaLake/DeltaLake.md](DeltaLake/DeltaLake.md) | ACID lakehouse, time travel, MERGE, Z-ORDER |
| 🧊 Iceberg | [Iceberg/Iceberg.md](Iceberg/Iceberg.md) | Open table format, hidden partitioning, snapshots |
| ❄️ Snowflake | [Snowflake/Snowflake.md](Snowflake/Snowflake.md) | Cloud DW, virtual warehouses, micro-partitions |
| 🧱 Databricks | [Databricks/Databricks.md](Databricks/Databricks.md) | Lakehouse platform, Unity Catalog, DLT, Photon |
| 🔷 Trino | [Trino/Trino.md](Trino/Trino.md) | Federated MPP SQL query engine |
| 🔧 dbt | [dbt/dbt.md](dbt/dbt.md) | ELT transformation, tests, lineage, semantic layer |
| 🔀 CDC (Debezium) | [CDC/CDC.md](CDC/CDC.md) | Log-based change data capture into Kafka |
| 🐿️ Flink | [Flink/Flink.md](Flink/Flink.md) | True low-latency stateful stream processing |
| 🚰 NiFi | [NiFi/NiFi.md](NiFi/NiFi.md) | Flow-based dataflow, provenance, edge ingestion |
| ⚙️ Dagster/Prefect | [Dagster/Dagster.md](Dagster/Dagster.md) | Asset-aware modern orchestration |
| ✅ Data Quality | [DataQuality/DataQuality.md](DataQuality/DataQuality.md) | Great Expectations, contracts, observability |
| 🐳 Containers | [Containers/Containers.md](Containers/Containers.md) | Docker & Kubernetes for data workloads |
| ♾️ CI/CD & DataOps | [CICD/CICD.md](CICD/CICD.md) | Testing, IaC, deploying pipelines |
| ☁️ Cloud (AWS) | [Cloud/Cloud.md](Cloud/Cloud.md) | S3, Glue, EMR, Athena, Redshift, Kinesis |

Plus an **Applied Playbook** ([APPLIED_PLAYBOOK.md](APPLIED_PLAYBOOK.md) / the 🧩 tab in the app):
reference architectures, a decision matrix, cross-stack performance patterns, anti-patterns,
cloud equivalents, a study path, and an interview-readiness checklist.

> **Want more topics?** See [ADD_A_TOPIC.md](ADD_A_TOPIC.md) — adding one is a single manifest line
> (or `node tools/new-topic.mjs <id> "<Name>"`, or just ask Claude to author it).

## 🧩 How each topic is structured

Every topic in the app has five modes:

1. **📖 Learn** — concept cards with copy-paste code.
2. **🃏 Flashcards** — flip-to-reveal term/definition drills.
3. **✅ Quiz** — multiple-choice with instant explanations and scoring.
4. **❓ Q&A Bank** — questions filtered by level: *Basic → Intermediate → Advanced → Scenario*.
5. **🛠️ Scenarios** — 20 applied, multi-tool problems per topic (**500 total**), each tagged
   **Beginner / Intermediate / Advanced** and filterable. Read the problem, reason out your own
   design, *then* expand the collapsible approach to compare with an expert's reasoning and tradeoffs.

Use the top search bar (or press `/`) to search every concept, answer, and command at once.

## 🗂️ Folder layout

```
On prem/
├── README.md                ← you are here
├── APPLIED_PLAYBOOK.md       ← cross-stack patterns & architectures
├── _Academy/                 ← the interactive app
│   ├── index.html            ← open this
│   ├── app.js                ← app logic
│   ├── resources.js          ← playbook content
│   ├── data/manifest.js      ← the topic list (edit this to add a topic)
│   ├── data/*.js             ← per-topic content (concepts, flashcards, quizzes, Q&A)
│   └── data/scenarios/*.js   ← per-topic leveled scenarios (20 each → window.SCENARIOS)
├── Hadoop/  … Spark/ …       ← original PDFs + generated <Topic>.md study note
```

> Source PDFs are preserved in place; each topic folder also gains a distilled `<Topic>.md`.
