window.TOPICS = window.TOPICS || [];
window.TOPICS.push({
  id: "databricks",
  name: "Databricks",
  icon: "🧱",
  color: "#ff3621",
  tagline: "Unified lakehouse platform: data-lake storage plus warehouse reliability, governance, and BI on one open copy of data.",
  sections: [
    {
      title: "What Databricks Is",
      body: "Databricks is a <b>unified, cloud-based lakehouse platform</b> built by the creators of Apache Spark, Delta Lake, and MLflow. It runs on AWS, Azure, and GCP and combines the cheap, open storage of a <b>data lake</b> with the reliability, ACID transactions, governance, and performance of a <b>data warehouse</b> — the <b>lakehouse</b>. One governed copy of data (in open Delta/Parquet) serves data engineering, streaming, SQL/BI, and ML."
    },
    {
      title: "The Lakehouse Idea",
      body: "Classic stacks split data across a <b>lake</b> (S3/ADLS/GCS — cheap, open, great for ML but no transactions or governance) and a separate <b>warehouse</b> (great for BI SQL but expensive and closed). You copy data between them, run two governance models, and pay twice. The lakehouse collapses these: warehouse features (ACID, schema enforcement, time travel, governance, fast SQL) sit <b>directly on lake storage</b> — one copy, open formats, no lock-in."
    },
    {
      title: "Control Plane vs Data Plane",
      body: "Databricks runs a <b>control plane</b> (Databricks-managed: web UI, job scheduler, notebooks, cluster manager, Unity Catalog metadata) and a <b>data plane</b> (compute clusters run <b>in your own cloud VPC</b>, and data stays in <b>your</b> object storage). Your data never leaves your cloud tenant — Databricks orchestrates the compute but only holds metadata centrally."
    },
    {
      title: "Workspaces & Notebooks",
      body: "A <b>workspace</b> is the collaborative environment holding notebooks, dashboards, jobs, ML experiments, and Git repos, deployed into a cloud region and attached to a Unity Catalog metastore. <b>Notebooks</b> are web-based documents mixing Python, SQL, Scala, and R in one place via magics (<code>%python</code>, <code>%sql</code>, <code>%md</code>). They support real-time co-editing, comments, version history, Git integration, and can run as job tasks."
    },
    {
      title: "Clusters: All-purpose vs Job",
      body: "An <b>all-purpose (interactive)</b> cluster is long-lived, shared for notebook dev — you pay for idle time. A <b>job cluster</b> is created when a job starts and <b>terminated when it finishes</b>, so it's cheaper and isolated. <b>Autoscaling</b> adds/removes workers within a min/max range based on pending Spark tasks. <b>Serverless</b> compute (SQL warehouses, jobs, notebooks) starts in seconds with no cluster to manage.",
      code: {
        lang: "python",
        src: "# Sizing a job cluster (Asset Bundle / API)\n{\n  \"spark_version\": \"15.4.x-scala2.12\",\n  \"node_type_id\": \"i3.xlarge\",\n  \"autoscale\": {\"min_workers\": 2, \"max_workers\": 8},\n  \"aws_attributes\": {\"availability\": \"SPOT_WITH_FALLBACK\"}\n}"
      }
    },
    {
      title: "Delta Lake & DBFS",
      body: "Databricks tables are <b>Delta</b> by default: Parquet data files plus a JSON/checkpoint <b>transaction log</b> (<code>_delta_log</code>) giving ACID, time travel, schema enforcement/evolution, and <code>MERGE</code>. <b>DBFS</b> (Databricks File System) is a legacy abstraction over cloud object storage mounted at <code>/</code>; modern practice favors <b>Unity Catalog Volumes</b> and direct cloud URIs for governance.",
      code: {
        lang: "sql",
        src: "SELECT * FROM prod.sales.orders VERSION AS OF 42;\nSELECT * FROM prod.sales.orders TIMESTAMP AS OF '2026-07-01';\nOPTIMIZE prod.sales.orders ZORDER BY (customer_id);\nVACUUM  prod.sales.orders RETAIN 168 HOURS;\nDESCRIBE HISTORY prod.sales.orders;"
      }
    },
    {
      title: "Unity Catalog (Governance & Lineage)",
      body: "<b>Unity Catalog</b> is central governance: a <b>3-level namespace</b> <code>catalog.schema.table</code>, ANSI <code>GRANT</code>/<code>REVOKE</code> access control, automatic <b>column- and table-level lineage</b>, data discovery, audit logs, <b>Volumes</b> for non-tabular files, and <b>Delta Sharing</b>. A <b>metastore</b> (one per region) sits above catalogs and is attached to workspaces, enabling cross-workspace governance.",
      code: {
        lang: "sql",
        src: "CREATE CATALOG IF NOT EXISTS prod;\nCREATE SCHEMA prod.sales;\nGRANT USAGE  ON CATALOG prod            TO `analysts`;\nGRANT SELECT ON TABLE prod.sales.orders TO `analysts`;\n-- column masking via dynamic view\nCREATE VIEW prod.sales.orders_masked AS\nSELECT order_id,\n  CASE WHEN is_account_group_member('pii_readers')\n       THEN email ELSE '***' END AS email\nFROM prod.sales.orders;"
      }
    },
    {
      title: "Photon Engine",
      body: "<b>Photon</b> is a <b>vectorized query engine written in C++</b> that transparently replaces parts of Spark's JVM execution for SQL and DataFrame operations. It's column-oriented and SIMD-optimized, delivering large speedups (often 2–3×+) on scans, joins, and aggregations with <b>no code change</b> — you just run on Photon-enabled compute. It powers Databricks SQL warehouses."
    },
    {
      title: "Auto Loader (cloudFiles)",
      body: "<b>Auto Loader</b> is incremental ingestion via the <code>cloudFiles</code> source: it loads <b>new files</b> from object storage as they arrive using file-notification (SNS/SQS, Event Grid) or directory listing, tracks processed files in a checkpoint for <b>exactly-once</b> ingestion, and supports schema inference/evolution. It scales to millions of files far better than re-listing directories.",
      code: {
        lang: "python",
        src: "bronze = (spark.readStream.format(\"cloudFiles\")\n  .option(\"cloudFiles.format\", \"json\")\n  .option(\"cloudFiles.schemaLocation\", \"/Volumes/prod/ops/_schema/orders\")\n  .load(\"s3://raw-landing/orders/\"))\n\n(bronze.writeStream\n  .option(\"checkpointLocation\", \"/Volumes/prod/ops/_ckpt/bronze\")\n  .trigger(availableNow=True)   # process backlog then stop\n  .toTable(\"prod.sales.bronze_orders\"))"
      }
    },
    {
      title: "Medallion Architecture",
      body: "A layered design that incrementally improves data quality: <b>Bronze</b> (raw ingested data, append-only), <b>Silver</b> (cleaned, deduplicated, conformed, joined), <b>Gold</b> (business aggregates/marts for BI and ML). Each layer is a set of Delta tables. Benefits: reproducibility (re-derive silver/gold from bronze), incremental quality, and clear lineage."
    },
    {
      title: "Delta Live Tables (DLT)",
      body: "<b>DLT</b> is a <b>declarative</b> pipeline framework: you define tables/views as functions returning DataFrames and DLT infers dependencies, builds the DAG, manages compute, handles incremental/streaming updates, enforces <b>data-quality expectations</b> (<code>@dlt.expect</code>), and provides monitoring, retries, and auto-recovery. You focus on <i>what</i> the data should be, not <i>how</i> to orchestrate it.",
      code: {
        lang: "python",
        src: "import dlt\nfrom pyspark.sql.functions import col\n\n@dlt.table\n@dlt.expect_or_drop(\"valid_amount\", \"amount > 0\")\ndef silver_orders():\n    return (dlt.read_stream(\"bronze_orders\")\n            .dropDuplicates([\"order_id\"])\n            .withColumn(\"amount\", col(\"amount\").cast(\"double\")))"
      }
    },
    {
      title: "Jobs / Workflows & Asset Bundles",
      body: "<b>Workflows</b> is the native orchestrator: multi-task DAGs of notebooks, DLT pipelines, SQL, Python, or dbt, with schedules, triggers, retries, and dependencies. <b>Databricks Asset Bundles (DABs)</b> package jobs, pipelines, notebooks, and cluster specs as version-controlled YAML deployed via the CLI to dev/staging/prod <b>targets</b> — IaC/CI-CD for the whole platform.",
      code: {
        lang: "bash",
        src: "databricks bundle validate\ndatabricks bundle deploy -t staging\ndatabricks bundle deploy -t prod\ndatabricks bundle run daily_sales -t prod"
      }
    },
    {
      title: "Databricks SQL & MLflow",
      body: "<b>Databricks SQL</b> is the BI experience (SQL editor, dashboards, alerts) running on <b>SQL warehouses</b> — Photon-powered elastic compute; <b>serverless</b> variants start in seconds and autoscale for spiky dashboards. BI tools (Power BI, Tableau, dbt) connect via JDBC/ODBC. <b>MLflow</b> (built in) tracks experiments, packages models, and registers them into Unity Catalog for governed deployment.",
      code: {
        lang: "python",
        src: "import mlflow, mlflow.sklearn\nmlflow.set_registry_uri(\"databricks-uc\")\nwith mlflow.start_run():\n    mlflow.log_metric(\"auc\", auc)\n    mlflow.sklearn.log_model(model, \"model\",\n        registered_model_name=\"prod.ml.churn\")"
      }
    }
  ],
  flashcards: [
    { front: "What is Databricks?", back: "A unified lakehouse platform built on Spark and Delta Lake — combining data-lake storage with warehouse features (ACID, governance, BI, ML) on one governed copy of data across AWS/Azure/GCP." },
    { front: "What is a lakehouse?", back: "An architecture putting warehouse-grade management (ACID, schema enforcement, time travel, governance, fast SQL) directly on data-lake object storage in open formats — one copy, no separate warehouse." },
    { front: "Control plane vs data plane?", back: "Control plane = Databricks-managed (UI, scheduler, UC metadata). Data plane = compute in YOUR cloud VPC and data in YOUR object storage. Your data never leaves your tenant." },
    { front: "All-purpose vs job cluster?", back: "All-purpose = long-lived, shared, interactive dev (pay for idle). Job = created per run and terminated after (cheaper, isolated). Use jobs/serverless for production." },
    { front: "How does autoscaling work?", back: "You set min/max workers; Databricks adds workers when Spark tasks are pending and removes them when idle. Only workers scale, not the driver." },
    { front: "What is DBFS?", back: "Databricks File System — a legacy abstraction over cloud object storage mounted at /. Modern practice prefers Unity Catalog Volumes and direct cloud URIs." },
    { front: "What is Delta Lake?", back: "Open storage layer: Parquet files + a transaction log (_delta_log) giving ACID transactions, time travel, schema enforcement/evolution, and MERGE. Default table format in Databricks." },
    { front: "Unity Catalog 3-level namespace?", back: "catalog.schema.table. A metastore (one per region) sits above catalogs and attaches to workspaces, enabling cross-workspace governance." },
    { front: "What does Unity Catalog provide?", back: "Central access control (GRANT/REVOKE), automatic column/table lineage, data discovery, audit logs, Volumes for files, and Delta Sharing." },
    { front: "What is Photon?", back: "A vectorized C++ query engine that transparently accelerates SQL/DataFrame ops (2–3×+) with no code change. Powers Databricks SQL warehouses." },
    { front: "What is Auto Loader?", back: "Incremental file ingestion via cloudFiles — loads new files from object storage using notifications or listing, tracks them in a checkpoint for exactly-once, with schema inference/evolution." },
    { front: "Medallion architecture layers?", back: "Bronze (raw, append-only) → Silver (cleaned, deduped, conformed) → Gold (business aggregates/marts for BI and ML). Each layer is Delta tables." },
    { front: "What is Delta Live Tables (DLT)?", back: "A declarative pipeline framework: define tables as functions; DLT infers dependencies, manages compute, handles incremental/streaming, enforces quality expectations, and auto-recovers." },
    { front: "What is a DLT expectation?", back: "A data-quality rule like @dlt.expect_or_drop(\"name\",\"cond\") that validates rows and can drop, warn, or fail the pipeline on violation." },
    { front: "Databricks SQL vs SQL warehouse?", back: "Databricks SQL = the BI experience (editor, dashboards, alerts). SQL warehouse = the Photon-powered elastic compute that runs those queries; serverless variants start in seconds." },
    { front: "What are Databricks Asset Bundles?", back: "IaC/CI-CD: package jobs, DLT pipelines, notebooks, and cluster specs as version-controlled YAML deployed via CLI to dev/staging/prod targets." },
    { front: "What does trigger(availableNow=True) do?", back: "Processes all available data (backlog) as micro-batches then stops — batch-like semantics with streaming's incremental checkpointing. Cost-efficient for periodic runs." },
    { front: "How does Delta give ACID on object storage?", back: "Optimistic concurrency + atomic mutual-exclusion on transaction-log filenames (00...05.json). Readers replay the log (checkpointed) to reconstruct table state." },
    { front: "Z-Order vs Liquid Clustering?", back: "Z-Order colocates data by a space-filling curve via OPTIMIZE ZORDER BY. Liquid Clustering (CLUSTER BY) auto-maintains clustering incrementally and is changeable over time." },
    { front: "Databricks vs Snowflake vs EMR?", back: "Databricks = unified lakehouse (DE+ML+BI on open data). Snowflake = SQL warehouse, easiest ops, more proprietary. EMR = raw self-managed Spark/Hadoop, cheapest control, high ops burden." }
  ],
  quiz: [
    { q: "What architecture does Databricks implement?", options: ["Data warehouse only", "Data lake only", "Lakehouse", "OLTP database"], answer: 2, explain: "Databricks pioneered the lakehouse — warehouse features on top of open data-lake storage." },
    { q: "Where does compute run and data reside in Databricks?", options: ["Both in Databricks' cloud account", "Compute in Databricks, data in your account", "Compute in your VPC, data in your object storage", "Both on-prem"], answer: 2, explain: "The data plane runs compute in your VPC and data stays in your object storage; the control plane is Databricks-managed." },
    { q: "Which cluster type is terminated automatically when its run finishes?", options: ["All-purpose cluster", "Job cluster", "SQL warehouse", "Driver node"], answer: 1, explain: "Job clusters are created for a run and terminated after, making them cheaper and isolated." },
    { q: "What gives Delta Lake its ACID guarantees?", options: ["A separate Postgres database", "The transaction log (_delta_log)", "HDFS replication", "ZooKeeper"], answer: 1, explain: "The _delta_log records atomic commits; optimistic concurrency + filename mutual-exclusion provide ACID on object storage." },
    { q: "Unity Catalog's 3-level namespace is:", options: ["database.table", "catalog.schema.table", "workspace.catalog.table", "region.catalog.table"], answer: 1, explain: "catalog.schema.table; a metastore (one per region) sits above catalogs." },
    { q: "What is Photon?", options: ["A notebook editor", "A vectorized C++ query engine", "A scheduler", "A storage format"], answer: 1, explain: "Photon is a vectorized C++ engine that transparently accelerates SQL/DataFrame workloads." },
    { q: "Which feature ingests new files incrementally from object storage?", options: ["Auto Loader (cloudFiles)", "DBFS mount", "MLflow", "Delta Sharing"], answer: 0, explain: "Auto Loader uses the cloudFiles source with checkpointing for exactly-once incremental file ingestion." },
    { q: "Correct order of medallion layers?", options: ["Gold → Silver → Bronze", "Silver → Bronze → Gold", "Bronze → Silver → Gold", "Bronze → Gold → Silver"], answer: 2, explain: "Bronze (raw) → Silver (clean/dedupe) → Gold (aggregates for BI/ML)." },
    { q: "Delta Live Tables is best described as:", options: ["A BI dashboard tool", "A declarative pipeline framework", "A cluster manager", "A file format"], answer: 1, explain: "DLT is declarative: you define tables and it manages dependencies, compute, quality, and recovery." },
    { q: "@dlt.expect_or_drop is used to:", options: ["Schedule jobs", "Enforce a data-quality rule and drop bad rows", "Autoscale clusters", "Register ML models"], answer: 1, explain: "It's a DLT expectation that validates rows and drops those failing the condition." },
    { q: "SQL warehouses in Databricks are powered by:", options: ["MapReduce", "Photon", "Hive on Tez", "Presto only"], answer: 1, explain: "SQL warehouses run the Photon engine; serverless variants add fast startup and autoscaling." },
    { q: "Databricks Asset Bundles are used for:", options: ["Real-time streaming", "IaC/CI-CD deployment of jobs and pipelines", "Data masking", "Model serving"], answer: 1, explain: "DABs package resources as version-controlled YAML deployed via CLI to dev/staging/prod targets." },
    { q: "What does trigger(availableNow=True) do?", options: ["Runs forever continuously", "Processes the backlog then stops", "Disables checkpointing", "Forces a full table scan every second"], answer: 1, explain: "It processes all available data as micro-batches then stops — cost-efficient batch-like runs." },
    { q: "To share data with an external partner without copying it, use:", options: ["DBFS mount", "Delta Sharing", "Sqoop", "A job cluster"], answer: 1, explain: "Delta Sharing is Unity Catalog's open protocol for sharing live data without copying." },
    { q: "Compared to Snowflake, Databricks is generally stronger at:", options: ["Zero-ops pure SQL BI", "Unified ML + streaming + open-format data engineering", "OLTP transactions", "Spreadsheet editing"], answer: 1, explain: "Databricks excels at unified DE+ML+BI on open data; Snowflake leans toward easy managed SQL warehousing." }
  ],
  qa: [
    { level: "basic", q: "What is Databricks?", a: "A unified analytics platform built on Apache Spark and Delta Lake that implements the <b>lakehouse</b> — data-lake storage plus warehouse features (ACID, governance, BI, ML) on one governed copy of data. Runs on AWS, Azure, and GCP." },
    { level: "basic", q: "What is a lakehouse?", a: "An architecture that puts warehouse-grade features (ACID, schema enforcement, time travel, governance, fast SQL) directly on data-lake object storage in open formats. One copy of data serves DE, streaming, BI, and ML — no separate warehouse." },
    { level: "basic", q: "What is Delta Lake?", a: "The open storage layer: Parquet data files plus a transaction log (<code>_delta_log</code>) providing ACID, time travel, schema enforcement/evolution, and <code>MERGE</code>. Databricks tables are Delta by default." },
    { level: "basic", q: "What is a Databricks workspace?", a: "The collaborative environment holding notebooks, dashboards, jobs, ML experiments, and Git repos. It's deployed into a cloud region and attached to a Unity Catalog metastore." },
    { level: "basic", q: "What is DBFS?", a: "The Databricks File System — a distributed abstraction over your cloud object storage mounted at <code>/</code> (paths like <code>/mnt/...</code>, <code>dbfs:/...</code>). Modern practice favors Unity Catalog Volumes and direct cloud URIs for governance." },
    { level: "basic", q: "What is a notebook?", a: "A web-based document of executable cells supporting Python, SQL, Scala, and R in one place via magics (<code>%python</code>, <code>%sql</code>, <code>%md</code>). It attaches to a cluster, supports real-time co-editing and Git, and can run as a job task." },
    { level: "basic", q: "What are the medallion layers?", a: "<b>Bronze</b> = raw ingested data (append-only); <b>Silver</b> = cleaned, deduplicated, conformed; <b>Gold</b> = business aggregates/marts for BI and ML. Each layer is Delta tables and can be re-derived from upstream." },
    { level: "intermediate", q: "All-purpose vs job cluster — when to use each?", a: "All-purpose (interactive) clusters are long-lived and shared for notebook dev — you pay for idle time. Job clusters are created per run and terminated after (cheaper, isolated). Interactive/exploration → all-purpose; scheduled production → job or serverless." },
    { level: "intermediate", q: "How does autoscaling work?", a: "You set a min/max worker range; Databricks watches pending Spark tasks and shuffle load, adding workers when work queues and removing them when idle. Only workers autoscale (not the driver). DLT's enhanced autoscaling scales down more aggressively for streaming." },
    { level: "intermediate", q: "What is Photon?", a: "A vectorized query engine written in C++ that transparently replaces parts of Spark's JVM execution for SQL and DataFrame ops. Column-oriented and SIMD-optimized, it gives 2–3×+ speedups on scans/joins/aggregations with no code change and powers SQL warehouses." },
    { level: "intermediate", q: "Explain the Unity Catalog 3-level namespace.", a: "<code>catalog.schema.table</code>. A metastore (one per region) sits above and is shared across workspaces; catalogs are the top isolation boundary (e.g. dev/prod), schemas (databases) group tables, and tables/views/volumes/models/functions are the leaf objects. Replaces the old 2-level Hive model." },
    { level: "intermediate", q: "What is Auto Loader?", a: "An incremental ingestion feature (<code>cloudFiles</code> source) that loads new files from object storage as they arrive — via file notification (SNS/SQS, Event Grid) or directory listing — tracking processed files in a checkpoint for exactly-once, with schema inference/evolution. Scales to millions of files.", code: { lang: "python", src: "(spark.readStream.format(\"cloudFiles\")\n  .option(\"cloudFiles.format\", \"json\")\n  .option(\"cloudFiles.schemaLocation\", \"/Volumes/prod/ops/_schema\")\n  .load(\"s3://raw-landing/orders/\"))" } },
    { level: "intermediate", q: "What is Delta Live Tables (DLT)?", a: "A declarative pipeline framework: you define tables/views as functions returning DataFrames and DLT infers dependencies, builds the DAG, manages compute, handles incremental/streaming, enforces quality expectations (<code>@dlt.expect</code>), and provides monitoring, retries, and auto-recovery." },
    { level: "intermediate", q: "What are Databricks SQL and SQL warehouses?", a: "Databricks SQL is the BI experience (SQL editor, dashboards, alerts). SQL warehouses are the Photon-powered elastic compute that runs the queries; serverless warehouses start in seconds and autoscale for spiky dashboards. BI tools connect via JDBC/ODBC." },
    { level: "intermediate", q: "What is MLflow on Databricks?", a: "A built-in ML lifecycle tool: track experiments (params/metrics/artifacts), package models, and register them — into Unity Catalog (<code>databricks-uc</code>) for governed versioning and deployment/serving.", code: { lang: "python", src: "with mlflow.start_run():\n    mlflow.log_metric(\"auc\", auc)\n    mlflow.sklearn.log_model(model, \"model\",\n        registered_model_name=\"prod.ml.churn\")" } },
    { level: "advanced", q: "How does Delta Lake provide ACID on object storage?", a: "Through the transaction log. Each commit writes an ordered JSON file describing added/removed files (an atomic action set). Readers replay the log (periodically checkpointed to Parquet) to reconstruct state. Concurrency uses optimistic concurrency control with mutual-exclusion on log filenames, so two writers can't create the same version — one retries." },
    { level: "advanced", q: "What is Z-Ordering / Liquid Clustering and why does it matter?", a: "Z-Ordering (<code>OPTIMIZE ... ZORDER BY</code>) colocates related data in files via a space-filling curve so queries skip most files (data skipping using min/max stats). Liquid Clustering (<code>CLUSTER BY</code>) is the newer replacement — declared once and maintained incrementally, changeable over time, no manual re-partitioning. Both cut scan volume dramatically." },
    { level: "advanced", q: "How does Databricks achieve exactly-once streaming?", a: "Structured Streaming + Delta: (1) a checkpoint records source offsets and progress; (2) idempotent, transactional Delta writes commit each micro-batch atomically with its batch id; (3) Auto Loader tracks source files. On failure it replays from the last committed offset without duplicating output. <code>foreachBatch</code> + <code>MERGE</code> extends this to upsert sinks." },
    { level: "advanced", q: "When would you pick DLT over hand-written streaming + Workflows?", a: "Pick DLT for declarative pipelines with built-in dependency management, quality expectations, incremental processing, and managed recovery/monitoring — less boilerplate. Pick hand-written streaming + Workflows for fine-grained trigger control, custom sinks/sources, or complex stateful logic DLT can't yet express. Many teams use DLT for the medallion core and custom jobs at the edges." },
    { level: "advanced", q: "What are Databricks Asset Bundles (DABs)?", a: "An IaC/CI-CD mechanism packaging a project's jobs, DLT pipelines, notebooks, ML models, and cluster specs as YAML (<code>databricks.yml</code>), version-controlled and deployed via the CLI to multiple targets (dev/staging/prod). They replace UI clicking with reproducible, reviewable, parameterized deployments and slot into GitHub Actions/Azure DevOps." },
    { level: "advanced", q: "How does Unity Catalog produce lineage?", a: "It automatically captures column- and table-level lineage by observing queries/jobs run through UC-governed compute — recording which upstream tables/columns feed each downstream table, view, notebook, dashboard, or model. Stored centrally and surfaced in the UI and lineage REST API without instrumentation; underpins impact analysis, auditing, and compliance." },
    { level: "advanced", q: "How do you optimize cost on Databricks?", a: "Use job/serverless clusters for pipelines (no idle cost), autoscale with sensible min/max, prefer Photon (fewer node-hours), use spot workers for fault-tolerant jobs, right-size instances, set auto-termination on interactive clusters, run backfills with <code>trigger(availableNow=True)</code>, OPTIMIZE/liquid-cluster hot tables, and monitor DBU consumption via system tables." },
    { level: "scenario", q: "A Databricks SQL dashboard on a huge orders table is slow and expensive. What do you do?", a: "Ensure it's a Delta table with stats; add Liquid Clustering (or Z-Order) on common filter/join keys and run <code>OPTIMIZE</code>; build a Gold pre-aggregated table so dashboards read summaries; run on a Photon serverless SQL warehouse sized to concurrency; enable result/query caching; partition by a low-cardinality date if useful and <code>VACUUM</code> stale files." },
    { level: "scenario", q: "Ingest continuous JSON files landing in S3 into a deduplicated, quality-checked table. How?", a: "Use Auto Loader (<code>cloudFiles</code>) into a Bronze Delta table with a checkpoint (exactly-once). Then a Silver step using <code>MERGE</code>/<code>dropDuplicates</code> and quality checks — cleanest as a DLT pipeline with <code>@dlt.expect_or_drop</code>. Schedule/trigger via Workflows (or DLT continuous mode) and govern everything with Unity Catalog." },
    { level: "scenario", q: "Two teams share the same data but need different PII access. Design it.", a: "Keep one governed copy in Unity Catalog. Grant the base table only to a privileged group; expose others via dynamic views using <code>is_account_group_member()</code>, column masks, and row filters so PII is redacted for non-privileged groups. Use separate catalogs/schemas for isolation, GRANT/REVOKE for access, UC lineage + audit logs for compliance, and Delta Sharing for external partners." },
    { level: "scenario", q: "Migrate a nightly Hive-on-HDFS + Sqoop warehouse to the lakehouse. How?", a: "Land extracts in cloud object storage; convert Hive/Parquet tables to Delta (<code>CONVERT TO DELTA</code>). Rewrite HiveQL as Spark SQL in a medallion layout. Replace Sqoop with Auto Loader/JDBC ingestion and Oozie with Databricks Workflows (or Airflow). Register everything in Unity Catalog for the governance Hive lacked, and serve BI on Photon SQL warehouses — gaining elastic compute, ACID, lineage, and open storage." }
  ],
  scenarios: [
    { title: "Streaming lakehouse: Kafka → Databricks → BI", problem: "Clickstream events flow through Kafka; the business wants near-real-time dashboards plus a clean historical table for ML, all on one governed platform.", solution: "A Structured Streaming job (or DLT) reads Kafka into a Bronze Delta table (raw payload + metadata). A Silver step parses JSON, casts types, and dedupes on event id via foreachBatch + MERGE with DLT expectations. A Gold step aggregates sessions/funnels for Databricks SQL dashboards; Silver feeds MLflow feature pipelines. Workflows orchestrates; Unity Catalog governs and provides end-to-end lineage from topic to dashboard.", stack: ["Kafka", "Spark Structured Streaming", "Delta Lake", "DLT", "Databricks SQL", "MLflow", "Unity Catalog"] },
    { title: "Migrating on-prem Hadoop/Hive to the lakehouse", problem: "A company runs nightly Hive-on-HDFS ETL with Sqoop ingestion and Oozie scheduling; it's slow, hard to govern, and expensive to scale.", solution: "Land source extracts in cloud object storage; convert Hive/Parquet tables to Delta (CONVERT TO DELTA). Rewrite HiveQL as Spark SQL in a medallion layout. Replace Sqoop with Auto Loader/JDBC ingestion and Oozie with Databricks Workflows (or Airflow calling Databricks). Register everything in Unity Catalog for the governance Hive lacked and run BI on Photon SQL warehouses — gaining elastic compute, ACID, lineage, and open storage.", stack: ["Hive", "HDFS", "Sqoop", "Spark SQL", "Delta Lake", "Auto Loader", "Workflows", "Unity Catalog", "Photon"] },
    { title: "Multi-environment CI/CD for a data platform", problem: "A data-engineering team deploys pipelines by clicking in the Databricks UI, causing dev/prod drift and no code review.", solution: "Model every job, DLT pipeline, and cluster spec in a Databricks Asset Bundle (databricks.yml) with dev/staging/prod targets. Store it in Git; a GitHub Actions workflow runs `databricks bundle validate` on PRs, then `bundle deploy -t staging` on merge and a gated `-t prod` deploy on release. Notebooks live in Repos; secrets in Databricks Secrets — yielding reproducible, reviewable, parameterized deployments.", stack: ["Databricks Asset Bundles", "Databricks CLI", "GitHub Actions", "Workflows", "DLT", "Unity Catalog"] },
    { title: "dbt + Databricks SQL for governed analytics engineering", problem: "Analysts want modular, tested SQL transformations on top of raw lakehouse tables with software-engineering discipline.", solution: "Use dbt with the dbt-databricks adapter pointed at a serverless SQL warehouse. dbt models materialize as Delta tables in Gold schemas; dbt tests enforce quality; docs/lineage complement Unity Catalog's. Airflow (or Workflows) triggers `dbt run` after the Spark/DLT Silver layer completes. BI tools read the Gold marts — splitting Spark/DLT for heavy ingest+cleaning from dbt for analytics-engineering SQL.", stack: ["dbt", "Databricks SQL", "Delta Lake", "Airflow", "Power BI", "Unity Catalog"] }
  ]
});
