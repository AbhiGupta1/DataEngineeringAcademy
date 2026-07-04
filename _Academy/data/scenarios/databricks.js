window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------- BEGINNER (6) ----------
  {
    topic: "databricks",
    level: "beginner",
    title: "All-purpose vs job cluster for a nightly ETL",
    problem: "Your nightly Spark ETL currently runs on a shared all-purpose cluster that stays up 24/7 so analysts can also use it interactively. Finance flags that this one cluster is your biggest DBU line item, yet the ETL only needs ~40 minutes a night. What compute do you run the scheduled job on, and why?",
    solution: "Move the scheduled ETL to a <b>job cluster</b> (or serverless jobs). A job cluster is spun up when the job starts and <b>terminated the moment it finishes</b>, so you pay only for the ~40 minutes of run time instead of 24h of idle DBUs. It's also isolated — the ETL no longer contends with analysts' ad-hoc queries or inherits libraries they installed. Keep a small auto-terminating all-purpose cluster for interactive dev only. <b>Gotcha:</b> job clusters cold-start (a few minutes) — fine for a nightly batch, but if you need sub-minute latency use serverless jobs instead.",
    stack: ["Databricks", "Workflows"]
  },
  {
    topic: "databricks",
    level: "beginner",
    title: "New JSON files keep landing in S3",
    problem: "A partner drops new JSON order files into <code>s3://raw/orders/</code> every few minutes — thousands of files a day. Your first instinct is a nightly batch job that reads the whole folder, but re-listing and re-reading everything is getting slow and occasionally reprocesses files. What's the idiomatic Databricks ingestion pattern?",
    solution: "Use <b>Auto Loader</b> (the <code>cloudFiles</code> source) to incrementally ingest only <i>new</i> files. It tracks which files it has already processed in a <b>checkpoint</b>, giving exactly-once ingestion without you diffing folders, and supports schema inference/evolution. For high file volumes enable <b>file-notification mode</b> (SNS/SQS) so it reacts to events instead of listing the whole prefix. Write to a Bronze Delta table with <code>trigger(availableNow=True)</code> to drain the backlog then stop, or run it continuously. <b>Gotcha:</b> never delete the checkpoint — that's what prevents reprocessing.",
    stack: ["Databricks", "Auto Loader", "Delta Lake", "S3"]
  },
  {
    topic: "databricks",
    level: "beginner",
    title: "Time-travel to recover a bad overwrite",
    problem: "An analyst accidentally ran an overwrite that replaced <code>prod.sales.orders</code> with a filtered subset. The table is Delta. Downstream dashboards are now wrong. It happened 20 minutes ago. How do you recover, and what should you check first?",
    solution: "Delta keeps a full <b>transaction log</b>, so you can time-travel. Run <code>DESCRIBE HISTORY prod.sales.orders</code> to find the version <i>before</i> the bad write, verify with <code>SELECT count(*) FROM orders VERSION AS OF N</code>, then restore with <code>RESTORE TABLE prod.sales.orders TO VERSION AS OF N</code>. This is atomic and near-instant because it just re-points the log to the older file set. <b>Gotcha:</b> time travel only works while the old data files still exist — if someone ran <code>VACUUM</code> with a short retention (< the default 7 days) the files may be gone. Check <code>DESCRIBE HISTORY</code> for a recent VACUUM before assuming recovery is possible.",
    stack: ["Databricks", "Delta Lake"]
  },
  {
    topic: "databricks",
    level: "beginner",
    title: "Grant analysts read-only on one schema",
    problem: "A new analytics team needs to query tables in <code>prod.sales</code> but must not see <code>prod.finance</code> and must never be able to modify anything. You're on Unity Catalog. How do you set this up correctly?",
    solution: "Grant at the right level in the <b>3-level namespace</b> (<code>catalog.schema.table</code>). Analysts need <code>USAGE</code> on the catalog and schema to traverse, plus <code>SELECT</code> on the objects — never write grants: <code>GRANT USAGE ON CATALOG prod TO `analysts`</code>, <code>GRANT USAGE ON SCHEMA prod.sales TO `analysts`</code>, <code>GRANT SELECT ON SCHEMA prod.sales TO `analysts`</code>. Because you never grant anything on <code>prod.finance</code>, it stays invisible to them — UC is deny-by-default. Prefer granting to a <b>group</b>, not individuals, so membership changes don't require re-granting. <b>Gotcha:</b> without <code>USAGE</code> on the parent catalog/schema, a <code>SELECT</code> grant on the table alone is not enough.",
    stack: ["Databricks", "Unity Catalog"]
  },
  {
    topic: "databricks",
    level: "beginner",
    title: "Why is the same query so much faster on this warehouse?",
    problem: "A teammate reports the identical aggregation query runs in 8s on one SQL warehouse and 25s on another, same data, same size. The fast one has 'Photon' in its config. Your manager asks whether it's worth enabling Photon everywhere, and whether it requires rewriting queries.",
    solution: "<b>Photon</b> is a vectorized query engine written in C++ that transparently replaces parts of Spark's JVM execution for SQL and DataFrame scans, joins, and aggregations. It's column-oriented and SIMD-optimized, so it commonly gives 2–3×+ speedups — with <b>no code change</b>; your SQL is identical. Enabling it is worth it for scan/join/aggregation-heavy analytics because faster queries finish in fewer node-hours, which can <i>lower</i> cost per query despite Photon's higher DBU rate. <b>Gotcha:</b> Photon accelerates SQL/DataFrame ops but not arbitrary Python UDFs or RDD code — a UDF-heavy job may see little benefit, so measure rather than assume.",
    stack: ["Databricks", "Photon", "Databricks SQL"]
  },
  {
    topic: "databricks",
    level: "beginner",
    title: "Structuring a raw feed into trustworthy tables",
    problem: "You're handed a single messy raw feed and told 'analysts need clean daily revenue, and data science needs the full cleaned history.' You're tempted to write one big transformation from raw straight to the aggregate. Why is that a bad idea, and what layering do you use?",
    solution: "Use the <b>medallion architecture</b>: <b>Bronze</b> (raw, append-only, exactly as received), <b>Silver</b> (cleaned, deduplicated, typed, conformed), <b>Gold</b> (business aggregates like daily revenue). One monolithic raw→aggregate job is brittle: you can't reprocess history when a bug is found, you lose the raw record for auditing, and data science can't get the cleaned-but-unaggregated grain they need. With layers you keep an immutable Bronze to re-derive everything, Silver serves DS, and Gold serves BI. <b>Gotcha:</b> resist 'cleaning' in Bronze — keep it faithful to the source so you can always replay.",
    stack: ["Databricks", "Delta Lake"]
  },

  // ---------- INTERMEDIATE (8) ----------
  {
    topic: "databricks",
    level: "intermediate",
    title: "Streaming lakehouse: Kafka → Databricks → BI",
    problem: "Clickstream events flow through Kafka at ~50k events/sec. The business wants near-real-time dashboards <i>and</i> a clean historical table for ML, all on one governed platform without standing up separate systems. Design the pipeline and justify the layering.",
    solution: "Read Kafka with Structured Streaming (or DLT) into a <b>Bronze</b> Delta table storing the raw payload plus Kafka metadata (topic, partition, offset) — cheap, replayable, exactly-once via checkpointed offsets. A <b>Silver</b> step parses JSON, casts types, and dedupes on event id using <code>foreachBatch + MERGE</code> (or DLT expectations). A <b>Gold</b> step aggregates sessions/funnels for Databricks SQL dashboards, while Silver feeds MLflow feature pipelines. Workflows orchestrates and Unity Catalog gives end-to-end lineage from topic to dashboard. <b>Why one platform:</b> the same Delta tables serve BI and ML with no copy, one governance model, and open storage. <b>Gotcha:</b> keep Bronze append-only so a Silver logic bug is fixable by replay.",
    stack: ["Kafka", "Spark Structured Streaming", "Delta Lake", "DLT", "Databricks SQL", "MLflow", "Unity Catalog"]
  },
  {
    topic: "databricks",
    level: "intermediate",
    title: "DLT vs hand-written streaming + Workflows",
    problem: "Your team is building the Bronze→Silver→Gold core for a new domain. One engineer wants Delta Live Tables; another wants hand-written Structured Streaming jobs orchestrated by Workflows. Both work. Under what conditions do you pick each, and what's the deciding factor here where the pipeline is a fairly standard medallion with quality checks?",
    solution: "For a <b>standard medallion with quality checks</b>, pick <b>DLT</b>: you declare tables as functions and it infers the DAG, manages compute, handles incremental/streaming updates, enforces expectations (<code>@dlt.expect_or_drop</code>), and gives retries, auto-recovery, and monitoring — far less boilerplate. Choose <b>hand-written streaming + Workflows</b> when you need fine-grained trigger control, custom/unsupported sources or sinks, or complex stateful logic (arbitrary <code>flatMapGroupsWithState</code>) DLT can't yet express. The deciding factor: DLT trades control for managed correctness, and a conventional medallion doesn't need that control. <b>Common pattern:</b> DLT for the core, hand-written jobs at the edges. <b>Gotcha:</b> DLT owns its tables — you can't freely mutate them with external jobs.",
    stack: ["Databricks", "DLT", "Spark Structured Streaming", "Workflows", "Delta Lake"]
  },
  {
    topic: "databricks",
    level: "intermediate",
    title: "Multi-environment CI/CD for a data platform",
    problem: "A data-engineering team deploys pipelines by clicking in the Databricks UI. Result: dev and prod have drifted, nobody reviews changes, and a cluster config that worked in dev fails in prod. Make deployment reproducible and reviewable.",
    solution: "Model every job, DLT pipeline, notebook, and cluster spec in a <b>Databricks Asset Bundle</b> (<code>databricks.yml</code>) with <code>dev</code>/<code>staging</code>/<code>prod</code> <b>targets</b> that parameterize catalog names, cluster sizes, and schedules. Store it in Git; a GitHub Actions workflow runs <code>databricks bundle validate</code> on PRs, <code>bundle deploy -t staging</code> on merge, and a gated <code>-t prod</code> deploy on release. Notebooks live in Repos and secrets in Databricks Secrets. This gives one source of truth, code review, and identical topology across environments — differences are explicit target overrides, not drift. <b>Gotcha:</b> keep environment-specific values in target variables, never hard-coded in notebooks, or you reintroduce drift.",
    stack: ["Databricks Asset Bundles", "Databricks CLI", "GitHub Actions", "Workflows", "DLT", "Unity Catalog"]
  },
  {
    topic: "databricks",
    level: "intermediate",
    title: "dbt + Databricks SQL for governed analytics engineering",
    problem: "Analysts want modular, tested SQL transformations on top of raw lakehouse tables with software-engineering discipline, but your heavy ingest and cleaning already run in Spark/DLT. Where do you draw the line between Spark/DLT and dbt, and how do they hand off?",
    solution: "Split by workload: <b>Spark/DLT</b> owns heavy ingestion and Bronze→Silver cleaning (streaming, big joins, schema evolution); <b>dbt</b> (via the <code>dbt-databricks</code> adapter on a serverless SQL warehouse) owns Silver→Gold analytics-engineering SQL. dbt models materialize as Delta tables in Gold schemas, dbt tests enforce quality, and its docs/lineage complement Unity Catalog's. Orchestrate so <code>dbt run</code> is triggered by Workflows (or Airflow) <i>after</i> the Silver layer lands, and BI tools read the Gold marts. <b>Why the split:</b> Spark handles what SQL can't express efficiently; dbt gives analysts version-controlled, testable models without needing Spark expertise. <b>Gotcha:</b> don't let both write the same tables — pick one owner per layer.",
    stack: ["dbt", "Databricks SQL", "Delta Lake", "Airflow", "Power BI", "Unity Catalog"]
  },
  {
    topic: "databricks",
    level: "intermediate",
    title: "Two teams, one dataset, different PII access",
    problem: "Marketing and Support both need <code>prod.customers</code>, but Support may see email/phone while Marketing must see them masked. You could copy the table twice with different columns, but that doubles storage and breaks lineage. Design a single-copy solution.",
    solution: "Keep <b>one governed copy</b> in Unity Catalog and control exposure with <b>dynamic views</b> and <b>column masks / row filters</b>. Grant the base table only to a privileged group; create a view (or attach a column-mask function) that returns real values only when <code>is_account_group_member('pii_readers')</code> and redacts otherwise, then grant the view to both teams. Marketing sees <code>***</code>, Support sees real data, from the same underlying rows — so storage isn't doubled, lineage stays intact, and audit logs record access. Use separate catalogs/schemas only for hard isolation boundaries. <b>Gotcha:</b> make sure non-privileged users can't reach the base table directly, or the masking view is pointless.",
    stack: ["Databricks", "Unity Catalog", "Delta Lake"]
  },
  {
    topic: "databricks",
    level: "intermediate",
    title: "Backfill a year of history without a runaway bill",
    problem: "You need to (re)process 12 months of files from S3 into a fresh Silver table one time, then keep it up to date going forward. Running a continuous stream over the whole backlog would hold an oversized cluster for hours at continuous-mode pricing. What trigger and cluster strategy do you use?",
    solution: "Use Auto Loader / Structured Streaming with <code>trigger(availableNow=True)</code>: it processes <b>all available data as micro-batches and then stops</b> — you get streaming's incremental checkpointing and exactly-once semantics with batch-like, finite cost. Run it on an <b>autoscaling job cluster</b> (with spot workers, since it's replayable) sized to chew through the backlog, then switch the ongoing pipeline to a small continuous or scheduled trigger. Because the checkpoint is shared, the ongoing run picks up exactly where the backfill stopped — no gaps or double-processing. <b>Gotcha:</b> <code>availableNow</code> respects <code>maxFilesPerTrigger</code>/<code>maxBytesPerTrigger</code>, so tune those to avoid one giant micro-batch that OOMs the cluster.",
    stack: ["Databricks", "Auto Loader", "Spark Structured Streaming", "Delta Lake", "S3"]
  },
  {
    topic: "databricks",
    level: "intermediate",
    title: "Governed MLflow model handoff to production",
    problem: "A data scientist has a churn model in a notebook and wants it deployed. Right now they pickle it to DBFS and email a path. You need reproducibility, versioning, access control, and lineage back to the training data. How do you structure this on Databricks?",
    solution: "Track training with <b>MLflow</b> (params, metrics, artifacts) and log the model, then <b>register it into Unity Catalog</b> (<code>mlflow.set_registry_uri('databricks-uc')</code>, <code>registered_model_name='prod.ml.churn'</code>). UC treats the model as a first-class governed object: versioned, GRANT/REVOKE access-controlled, and lineage-linked to the exact tables/features it was trained on. Promote versions with aliases (e.g. <code>@champion</code>) and serve via Model Serving or batch inference — no pickled files, no emailed paths. <b>Why UC over the workspace registry:</b> one governance model across data <i>and</i> models, plus cross-workspace sharing. <b>Gotcha:</b> log the training data version/table so the lineage is complete and the run is reproducible.",
    stack: ["Databricks", "MLflow", "Unity Catalog", "Delta Lake"]
  },
  {
    topic: "databricks",
    level: "intermediate",
    title: "Serverless vs classic SQL warehouse for spiky BI",
    problem: "An executive dashboard is hit hard 8–10am, lightly midday, and not at all overnight. On a classic SQL warehouse you either keep it running (paying for idle) or accept a multi-minute cold start each morning. Users complain about both cost and the morning lag. What do you choose and why?",
    solution: "Use a <b>serverless SQL warehouse</b>. It starts in <b>seconds</b> (Databricks keeps a warm compute pool) so the 8am spike doesn't hit a multi-minute cold start, and it autoscales clusters up for concurrency then back down, so you stop paying for idle overnight. Classic warehouses tie you to either idle cost or slow starts because the compute lives in your VPC and must be provisioned. Pair it with Photon (default on SQL warehouses) and result caching so repeated dashboard loads are near-free. <b>Tradeoff to state:</b> serverless has a higher DBU rate and runs in Databricks' account (a governance/compliance consideration some regulated orgs must weigh) — but for spiky BI the elimination of idle + cold-start usually wins on total cost and UX.",
    stack: ["Databricks SQL", "Photon", "Unity Catalog"]
  },

  // ---------- ADVANCED (6) ----------
  {
    topic: "databricks",
    level: "advanced",
    title: "Slow, expensive dashboard on a huge orders table",
    problem: "A Databricks SQL dashboard over a 4 TB <code>orders</code> Delta table scans nearly the whole table for every widget, costs a fortune, and takes 40+ seconds. Filters are almost always on <code>event_date</code> and joins on <code>customer_id</code>. Walk through diagnosis and the layered fix.",
    solution: "First confirm it's the scan: check the query profile for files/bytes read vs returned — a huge read/return ratio means poor <b>data skipping</b>. Fixes, in order of leverage: <ul><li>Add <b>Liquid Clustering</b> (<code>CLUSTER BY (event_date, customer_id)</code>) or Z-Order on those keys and run <code>OPTIMIZE</code> so min/max stats let the engine skip most files.</li><li>Build a <b>Gold pre-aggregated table</b> so dashboards read summaries, not raw rows — the single biggest win for BI.</li><li>Run on a <b>Photon serverless warehouse</b> sized to concurrency, and enable result/query caching for repeated loads.</li><li><code>VACUUM</code> stale files and ensure stats are collected on filter/join columns.</li></ul><b>Gotcha:</b> don't over-partition by high-cardinality columns (e.g. customer_id) — tiny files hurt more than they help; cluster on them instead of physically partitioning.",
    stack: ["Databricks SQL", "Delta Lake", "Photon", "Unity Catalog"]
  },
  {
    topic: "databricks",
    level: "advanced",
    title: "The tiny-files problem is killing a streaming table",
    problem: "A Structured Streaming job writes to a Silver Delta table every 10 seconds. After a month, reads on that table have gotten dramatically slower and the driver spends ages in query planning. Storage shows millions of ~50 KB Parquet files. What's happening and how do you fix it without stopping ingestion?",
    solution: "Frequent micro-batches each commit a few tiny files, so the table accumulates <b>millions of small files</b>; every read must open and plan across all of them, and the transaction log gets huge — classic small-files problem. Fixes: <ul><li>Enable <b>auto-compaction</b> and <b>optimized writes</b> (<code>delta.autoOptimize.autoCompact</code> / <code>optimizeWrite</code>) so the writer coalesces files inline.</li><li>Schedule periodic <code>OPTIMIZE</code> (or use <b>Liquid Clustering</b>, which compacts as it clusters) to bin-pack into ~128 MB–1 GB files.</li><li>Increase the streaming trigger interval if 10s latency isn't truly required — fewer, larger batches.</li><li><code>VACUUM</code> to remove the now-unreferenced small files and shrink the log; checkpoint the log.</li></ul><b>Gotcha:</b> run <code>OPTIMIZE</code> concurrently-safe (it's a metadata-level rewrite) but watch for conflicts with the streaming writer — Delta handles this with optimistic concurrency, though heavy contention may force retries; schedule OPTIMIZE in low-write windows.",
    stack: ["Databricks", "Spark Structured Streaming", "Delta Lake"]
  },
  {
    topic: "databricks",
    level: "advanced",
    title: "Data skew stalls one task in a giant join",
    problem: "A nightly Silver job joining <code>events</code> to <code>accounts</code> on <code>account_id</code> runs fine most nights but occasionally one task runs 30× longer than the rest and the whole stage hangs behind it. The Spark UI shows one partition with billions of rows. Diagnose and fix without just throwing a bigger cluster at it.",
    solution: "This is <b>data skew</b>: a few hot <code>account_id</code>s (e.g. a null/placeholder or a mega-account) hash to one partition, so one task processes most of the data while others idle — bigger clusters don't help because it's one task, not total capacity. Fixes: <ul><li>Enable <b>Adaptive Query Execution</b> (AQE) skew-join handling, which automatically splits skewed partitions at runtime — often the whole fix.</li><li>If a key like <code>account_id IS NULL</code> is the culprit, filter/handle it separately.</li><li><b>Salt</b> the hot keys (append a random bucket to the join key on both sides, then aggregate) to spread them across tasks.</li><li>If <code>accounts</code> is small, force a <b>broadcast join</b> to eliminate the shuffle entirely.</li></ul><b>Gotcha:</b> confirm skew in the Spark UI (one partition's shuffle-read dwarfs the rest) before salting — salting adds complexity and is wasted effort if the real problem is, say, a cartesian explosion from a bad join key.",
    stack: ["Databricks", "Spark", "Delta Lake"]
  },
  {
    topic: "databricks",
    level: "advanced",
    title: "Concurrent writers keep failing with a Delta conflict",
    problem: "Two jobs write to the same Delta table: a streaming <code>MERGE</code> upserting late events and a nightly <code>OPTIMIZE</code>/backfill. Intermittently one fails with a <code>ConcurrentModificationException</code>/metadata conflict and has to retry. Is this a bug, and how do you make concurrent writes safe and efficient?",
    solution: "It's not a bug — Delta uses <b>optimistic concurrency control</b>: each writer reads a table version, does work, and commits only if no conflicting change landed meanwhile; if one did, the later writer <b>fails and must retry</b> against the new version. It's expected under concurrent writers touching overlapping files. To reduce conflicts: <ul><li>Make writers touch <b>disjoint data</b> — e.g. partition/cluster so <code>MERGE</code> and backfill hit different files; Delta conflict detection is file-level.</li><li>Narrow the <code>MERGE</code> condition so it prunes to specific partitions rather than scanning the whole table.</li><li>Add <b>retry logic</b> with backoff around commits, and schedule <code>OPTIMIZE</code> in a low-write window.</li><li>Consider <b>Liquid Clustering</b>, whose incremental compaction conflicts less than bulk <code>OPTIMIZE</code>.</li></ul><b>Gotcha:</b> blind append-only writers rarely conflict; it's overlapping <code>MERGE</code>/<code>UPDATE</code>/<code>DELETE</code>/<code>OPTIMIZE</code> on the same files that do — design for disjoint file access first, retries second.",
    stack: ["Databricks", "Delta Lake", "Spark Structured Streaming"]
  },
  {
    topic: "databricks",
    level: "advanced",
    title: "DBU bill doubled month-over-month — find the cause",
    problem: "Finance reports Databricks spend jumped 2× with no obvious new workload. You have Unity Catalog system tables (billing, compute) but no single dashboard. Systematically find the driver and propose controls, without blindly cutting cluster sizes.",
    solution: "Attribute before you cut. Query the <b>system tables</b> (<code>system.billing.usage</code> joined to <code>system.compute</code>) grouped by workspace, SKU, cluster/warehouse, and tag to find where DBUs actually grew. Common culprits: an <b>all-purpose cluster left running</b> without auto-termination, a serverless warehouse with too-high auto-stop or over-aggressive autoscaling, a streaming job stuck in continuous mode that should be <code>availableNow</code>, or a runaway backfill re-listing millions of files. Controls, once you know the source: enforce <b>auto-termination</b> on interactive clusters, move pipelines to <b>job/serverless</b> compute, use <b>spot</b> workers for fault-tolerant jobs, right-size instances, and require <b>cost tags</b> so future spend is attributable. Set <b>budget alerts</b> on the billing tables. <b>Gotcha:</b> Photon and serverless have higher per-DBU rates but often <i>lower</i> total cost via fewer node-hours — judge on total spend per workload, not the sticker DBU rate.",
    stack: ["Databricks", "Unity Catalog", "Databricks SQL", "Photon"]
  },
  {
    topic: "databricks",
    level: "advanced",
    title: "Streaming pipeline replays and produces duplicates after a crash",
    problem: "A Structured Streaming job reading Kafka and writing to a Delta Silver table crashed mid-batch. After restart, downstream consumers report duplicate rows for the period around the crash. The team assumed Delta gives exactly-once automatically. Where did exactly-once break, and how do you guarantee it end to end?",
    solution: "Exactly-once holds only if the <b>whole path</b> is idempotent/transactional. Delta's native sink is exactly-once because each micro-batch commits atomically with its batch id, so a replay of the same batch is deduplicated by the log. Duplicates almost always come from a <b>custom sink or <code>foreachBatch</code></b> that isn't idempotent — e.g. writing to an external system, or a <code>MERGE</code> whose match key doesn't uniquely identify the row, so a replayed batch inserts again. Fixes: <ul><li>Use the native Delta sink where possible; for upserts use <code>foreachBatch</code> + <code>MERGE</code> on a true unique key and pass the <b>batchId</b> to make the write idempotent.</li><li>Ensure the <b>checkpoint</b> is intact and not shared/copied between jobs (a duplicated checkpoint replays offsets).</li><li>Dedupe on event id in Silver as a backstop.</li></ul><b>Gotcha:</b> at-least-once from the source (Kafka) is fine; it's the sink's idempotency that upgrades it to exactly-once — never delete or fork the checkpoint, and never use a non-idempotent external write inside <code>foreachBatch</code> without your own dedupe/transaction.",
    stack: ["Databricks", "Kafka", "Spark Structured Streaming", "Delta Lake"]
  }
);
