window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "dagster",
    level: "beginner",
    title: "Task-centric vs. asset-centric: modeling one pipeline",
    problem: "Your team's Airflow DAG has tasks <code>extract_orders &rarr; clean_orders &rarr; load_orders</code>. Analysts keep asking 'is the <code>orders</code> table fresh, and did clean succeed?' but the DAG only shows task green/red, not data state. You're re-modeling this in Dagster. How do you structure it, and what does the switch buy you?",
    solution: "Declare three <b>software-defined assets</b> — <code>raw_orders</code>, <code>orders_clean</code>, <code>orders_final</code> — where each is a Python function and downstream deps are inferred from parameter names, not hand-wired ordering. <ul><li>The graph, lineage, and staleness are now derived from the <i>data</i> you produce, not the tasks.</li><li>Dagster records each materialization, so analysts get a lineage view answering 'when was <code>orders</code> last built and did its checks pass'.</li></ul> Tasks become an implementation detail; the asset is the contract. The gotcha: don't just wrap each old task in <code>@op</code> and call it done — that keeps you task-centric and throws away lineage/freshness, the whole reason to move.",
    stack: ["Dagster", "Airflow"]
  },
  {
    topic: "dagster",
    level: "beginner",
    title: "Inferring dependencies from function parameters",
    problem: "A teammate writes <code>@asset def orders_clean(raw_orders): ...</code> but also manually passes <code>deps=[raw_orders]</code> and imports the upstream function to call it inside the body. The graph shows a duplicated/odd edge. What's the correct idiom for wiring one asset to another?",
    solution: "In Dagster the dependency is expressed by the <b>parameter name matching the upstream asset's key</b> — the function receives the <i>materialized value</i> (loaded by the IO manager), you never call the upstream function yourself. So <code>def orders_clean(raw_orders): return raw_orders[raw_orders.amount>0]</code> is complete. <ul><li>Use <code>deps=[...]</code> only for a <i>non-loaded</i> dependency (you need the ordering but not the data value).</li><li>Calling the upstream function inside the body re-executes it, bypassing the IO manager and breaking the lineage/caching model.</li></ul> The gotcha: mixing a parameter dependency <i>and</i> a manual <code>deps</code>/direct call double-declares the edge and re-runs work.",
    stack: ["Dagster"]
  },
  {
    topic: "dagster",
    level: "beginner",
    title: "A first asset check for data quality",
    problem: "Your <code>orders_clean</code> asset occasionally lets negative <code>amount</code> rows through after an upstream schema change, and nobody notices until a finance report looks wrong. You want the pipeline itself to catch this. What's the minimal, observable fix in Dagster?",
    solution: "Bind an <b>asset check</b> to the asset with <code>@asset_check(asset=orders_clean)</code> that counts offending rows and returns <code>AssetCheckResult(passed=bad==0, metadata={'bad_rows': bad})</code>. <ul><li>It runs on every materialization, and the pass/fail is recorded <i>alongside</i> the materialization and shown inline in the lineage graph — data quality becomes first-class and observable, not a separate test suite nobody looks at.</li><li>Set the check to <b>blocking</b> if downstream marts must not consume bad data.</li></ul> Prefer a warehouse-side count over pulling the frame into memory if the table is large. The gotcha: a non-blocking check that fails silently still lets bad data flow downstream — decide blocking vs. warning deliberately.",
    stack: ["Dagster", "Great Expectations"]
  },
  {
    topic: "dagster",
    level: "beginner",
    title: "Resource injection: swapping prod vs. test",
    problem: "Your ingestion asset calls a live REST API directly with a hard-coded base URL and key. Unit tests hit the real API (slow, flaky, and it burns quota). You want to test the transform logic without the network. How does Dagster solve this cleanly?",
    solution: "Model the API client as a <b>resource</b> (<code>ConfigurableResource</code>) and take it as an asset parameter: <code>@asset def raw(api: ApiClient): return api.fetch()</code>. In tests inject a <code>FakeApi()</code> returning canned data via <code>materialize([raw], resources={'api': FakeApi()})</code>. <ul><li>Business logic depends on the <i>interface</i>, not a concrete client, so prod and test differ only in which implementation is bound in <code>Definitions</code>.</li><li>Secrets/config live in the resource (env-driven), not in the asset body.</li></ul> The gotcha: don't instantiate the client inside the asset body — that re-couples logic to config and defeats the whole point of resources.",
    stack: ["Dagster"]
  },
  {
    topic: "dagster",
    level: "beginner",
    title: "Prefect: flow + task with retries for a flaky API",
    problem: "You have a working Python script that pulls three endpoints and writes to S3. The API times out ~5% of the time and the whole script dies with no retry and no logs. You want scheduling, retries, and visibility with the least rework. What do you do?",
    solution: "Wrap the entrypoint in <code>@flow</code> and the network-bound pull in <code>@task(retries=3, retry_delay_seconds=[5,30,120])</code>. <ul><li>Each endpoint pull now retries independently with backoff; the flow gives you a run in the Prefect UI with states, logs, and artifacts.</li><li>Move the S3 credentials into a <b>block</b> so keys leave the code.</li></ul> This is a decorator-level change — no re-architecture into an asset model you don't need yet. The gotcha: put retries on the <i>task</i> (the retryable I/O unit), not only the flow; a flow-level retry re-runs everything, including work that already succeeded.",
    stack: ["Prefect", "S3"]
  },
  {
    topic: "dagster",
    level: "beginner",
    title: "Choosing a starting orchestrator for 40 cron scripts",
    problem: "A team runs 40 unrelated Python scripts via crontab: API pulls, an ML retrain, report emails. No retries, no logs, silent failures. They want observability fast and are wary of a big migration. Dagster, Prefect, or Airflow — and why?",
    solution: "Start with <b>Prefect</b> for the lightest lift: wrap each <code>main()</code> in <code>@flow</code>, decorate expensive I/O with <code>@task(retries=...)</code>, move credentials to blocks, and create deployments on cron schedules pointing at a process work pool. You immediately get retries, logs, states, and a UI without re-modeling scripts as assets. <ul><li>Choose <b>Dagster</b> instead if these scripts actually form a data platform where lineage/freshness/quality matter (e.g. tables analysts depend on).</li><li>Keep <b>Airflow</b> only if the team is already deep in it and needs its provider ecosystem.</li></ul> The gotcha: don't force 40 heterogeneous scripts into an asset graph they don't warrant — asset-centric shines when the <i>state of your data</i> is the product.",
    stack: ["Prefect", "Dagster", "Airflow"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "dagster",
    level: "intermediate",
    title: "Partitioned assets over an S3 date layout",
    problem: "Raw events land in <code>s3://raw/{date}/</code>. Today one non-partitioned asset reprocesses <i>all</i> history every run — slow and wasteful — and there's no way to know which days are done. You have 2 years of data and a nightly SLA. How do you restructure the asset?",
    solution: "Attach a <code>DailyPartitionsDefinition(start_date=...)</code> and make the asset a <b>pure function of <code>context.partition_key</code></b>: read <code>s3://raw/{day}/</code>, write <code>s3://curated/{day}/</code>. <ul><li>Each partition materializes independently with its own history, so Dagster tracks materialized/missing/stale per day and a nightly schedule only builds the new partition.</li><li>Re-running any day overwrites deterministically — idempotent by construction.</li></ul> Bind an IO manager so storage location is derived from the partition key uniformly. The gotcha: any non-partition input (a 'read everything since X' query, or wall-clock <code>now()</code>) breaks determinism and makes backfills non-reproducible — the partition key must fully drive I/O.",
    stack: ["Dagster", "S3", "Spark"]
  },
  {
    topic: "dagster",
    level: "intermediate",
    title: "Backfilling 6 months after a transform bug",
    problem: "You fix a bug in a daily aggregation and must reprocess 180 days of a partitioned asset whose downstream feeds dbt marts in Snowflake. Some days' source files are known-bad and will fail. You need to reprocess without re-running the good days twice or blocking on failures. Design it.",
    solution: "Because the asset is a pure function of its partition key, launch a <b>backfill</b> over the 180-day range (UI or <code>dagster asset backfill --partition-range</code>). <ul><li>Dagster tracks <b>per-partition status</b>, so you retry only the days that fail rather than restarting the whole range.</li><li>Downstream dbt marts (via dagster-dbt) re-materialize for affected partitions, keeping lineage intact.</li><li>Push the heavy compute to Spark/Snowflake (<code>MERGE</code>/overwrite by date) so a partial failure is safe to retry.</li></ul> Throttle concurrency so 180 simultaneous Spark jobs don't melt the cluster or blow warehouse cost. The gotcha: if the write isn't partition-scoped and idempotent, a retried day double-counts — verify overwrite/MERGE semantics before backfilling.",
    stack: ["Dagster", "dbt", "Snowflake", "Spark"]
  },
  {
    topic: "dagster",
    level: "intermediate",
    title: "IO manager choice: return values vs. warehouse-native",
    problem: "Your dbt models run in Snowflake, but your upstream Python assets return pandas DataFrames that a default IO manager pickles to S3. Data is now split across two storage systems, and a 40M-row DataFrame OOMs the run. Where's the design error and how do you fix it?",
    solution: "The error is treating a large warehouse table as a Python return value. Choose the IO manager by <i>where the data actually lives</i>: <ul><li>For assets whose data is a Snowflake table, use a <b>Snowflake IO manager</b> (or model them as dbt assets) so the value never leaves the warehouse — you pass table references, not frames.</li><li>Reserve DataFrame-returning assets for genuinely small results, and prefer pushing compute down with SQL/Spark.</li></ul> This keeps one storage system, avoids materializing 40M rows in Python, and lets Snowflake do the join. The gotcha: the default fs/pickle IO manager is fine for small local dev but silently doesn't scale — pick storage-appropriate IO managers per asset group, not one global default.",
    stack: ["Dagster", "Snowflake", "dbt"]
  },
  {
    topic: "dagster",
    level: "intermediate",
    title: "dagster-dbt: stitching lineage across the boundary",
    problem: "You have Python ingestion assets and a mature dbt project on Snowflake, but they live in two disconnected UIs — analysts can't see that <code>raw_orders</code> (Python) feeds <code>stg_orders</code> (dbt). You want one lineage graph and dbt tests visible as quality signals. How?",
    solution: "Use <code>@dbt_assets(manifest=...)</code> to turn every dbt model/seed/snapshot/test into a Dagster asset, then <b>connect the boundary</b> by mapping dbt sources to your upstream Python asset keys (via a custom <code>DagsterDbtTranslator</code> or matching source names). <ul><li>Now <code>raw_orders &rarr; stg_orders &rarr; marts</code> is one graph; dbt tests surface as <b>asset checks</b>.</li><li>Run models with <code>dbt.cli(['build']).stream()</code> so results/metadata flow back to Dagster.</li></ul> One unified lineage + quality view over Python and SQL. The gotcha: if source names don't line up, dbt models render as a disconnected island — the translator/source-mapping is what actually stitches the two halves; skipping it defeats the integration.",
    stack: ["Dagster", "dbt", "Snowflake"]
  },
  {
    topic: "dagster",
    level: "intermediate",
    title: "Sensor with a cursor for late-arriving files",
    problem: "Files arrive irregularly in S3 — sometimes at 02:00, sometimes at 06:00. A fixed cron either fires before data lands or wastes hours waiting. You must process each new file exactly once, promptly, without reprocessing old ones. Schedule or sensor, and how do you avoid duplicates?",
    solution: "Use a <b>sensor</b>, not a schedule: poll S3 for keys newer than <code>context.cursor</code>, emit one <code>RunRequest(partition_key=k)</code> per new file, and advance the cursor to the last key seen. <ul><li>The cursor is Dagster's memory of what it already dispatched, so re-evaluation doesn't re-fire on old files — exactly-once dispatch.</li><li>Combine with a partitioned asset so each file maps to a partition and gets its own materialization/lineage.</li></ul> Keep a schedule only as a backstop for missed events. The gotcha: without advancing the cursor (or using a stable run key), the sensor re-emits every file on each tick — duplicate runs and double-counted data.",
    stack: ["Dagster", "S3"]
  },
  {
    topic: "dagster",
    level: "intermediate",
    title: "Prefect dynamic fan-out over unknown file count",
    problem: "A nightly Prefect flow must process an <i>unknown</i> number of files (could be 5, could be 500), load each concurrently, retry per-file, and aggregate a summary. Airflow's static DAG made this painful. How do you build it in Prefect, and when would you reach for Dagster instead?",
    solution: "In the <code>@flow</code>, list files at runtime and <b>dynamically map</b>: <code>results = process_file.map(files)</code> with <code>process_file</code> given <code>retries=3, retry_delay_seconds=[5,30,120]</code> and a Thread/Dask task runner + <code>.submit()</code> for concurrency; a final task aggregates. Because Prefect's DAG is discovered at runtime, this is just Python — no <code>.expand()</code> gymnastics. <ul><li>Deploy to a work pool on a nightly cron.</li><li>Reach for <b>Dagster</b> if the <i>loaded tables</i> need lineage, freshness SLAs, and partition tracking — model them as partitioned assets instead.</li></ul> The gotcha: without <code>.submit()</code>/a task runner, <code>.map</code> still runs, but serially — you get fan-out modeling without the concurrency you wanted.",
    stack: ["Prefect", "Dask", "S3"]
  },
  {
    topic: "dagster",
    level: "intermediate",
    title: "Great Expectations vs. native asset checks",
    problem: "Your org already has a Great Expectations suite for critical tables, but its results live outside the orchestrator and don't block bad data from reaching dbt marts. You're consolidating quality onto Dagster. Do you rip out GE, and how do checks gate the pipeline?",
    solution: "You don't have to rip out GE — but the results must become <b>asset checks</b> so they're recorded in lineage and can gate downstream. Two viable paths: <ul><li>Wrap the GE validation inside an <code>@asset_check</code> that returns <code>AssetCheckResult(passed=..., metadata=...)</code>, keeping your existing expectations.</li><li>Or port simple assertions (not-null, row counts, uniqueness) to native checks and reserve GE for rich profiling/distributional expectations.</li></ul> Make the checks blocking on the assets that feed marts so bad data can't propagate. The gotcha: quality signals that live outside the orchestrator are invisible to reconciliation — a failing GE run that doesn't stop the materialization is documentation, not a control.",
    stack: ["Dagster", "Great Expectations", "dbt", "Snowflake"]
  },
  {
    topic: "dagster",
    level: "intermediate",
    title: "Multi-dimensional partitions: date × region",
    problem: "Events must be processed per <code>date</code> AND per <code>region</code> (US, EU, APAC) — EU has data-residency rules so its compute must run in an EU account. A backfill for one region shouldn't touch others, and you need to see which (date, region) cells are done. How do you model this?",
    solution: "Use a <b>MultiPartitionsDefinition</b> combining a <code>DailyPartitionsDefinition</code> and a <code>StaticPartitionsDefinition(['US','EU','APAC'])</code>. <ul><li>Each (date, region) cell materializes independently with its own status, so a backfill can target a single region's date range without touching others.</li><li>Derive the compute target/resource from the region dimension so EU partitions run against the EU account, satisfying residency.</li></ul> The 2-D status grid tells analysts exactly which cells are missing/stale. The gotcha: multi-dim partition counts multiply (365 days × 3 regions = 1095 cells) — a naive full backfill launches a thousand runs, so scope by dimension and cap concurrency, and beware residency leaks if the region doesn't drive the resource selection.",
    stack: ["Dagster", "Spark", "S3"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "dagster",
    level: "advanced",
    title: "End-to-end: Kafka → Spark → dbt → Snowflake on Dagster",
    problem: "Clickstream lands in Kafka. A nightly batch must drain raw events to S3, run a Spark sessionization, build dbt marts in Snowflake, validate quality, and give analysts one lineage + freshness view — with late files fast-pathed and <code>revenue_daily</code> flagged when stale. Design the full asset graph and its automation.",
    solution: "Model everything as assets on a daily partition. <ul><li><code>raw_events</code> drains Kafka offsets to <code>s3://raw/{date}/</code> via a <code>KafkaResource</code> (offset range scoped to the partition).</li><li><code>sessionized_events</code> submits a Spark job (EMR/Databricks) over that partition, writing curated parquet.</li><li><code>dagster-dbt</code> turns staging + marts into downstream Snowflake assets; asset checks assert row counts and not-null keys.</li><li>A schedule fires the daily partition at 03:00; a <b>sensor</b> fast-paths late files; an <b>AutomationCondition</b>/freshness policy keeps <code>revenue_daily</code> fresh and red past SLA.</li></ul> Analysts see Kafka &rarr; S3 &rarr; Spark &rarr; dbt &rarr; Snowflake &rarr; BI with checks inline. The gotcha: Kafka offset draining must be partition-idempotent (commit offsets only after the S3 write lands) or a retried partition drops or double-reads events.",
    stack: ["Kafka", "Spark", "dbt", "Snowflake", "S3", "Dagster"]
  },
  {
    topic: "dagster",
    level: "advanced",
    title: "Run launcher vs. executor: isolation vs. overhead",
    problem: "A shared Dagster deployment runs everything in one process; a memory-hungry Spark-submit asset OOMs the daemon and takes unrelated runs down with it. You're on Kubernetes. You need per-run isolation and per-step parallelism without paying pod-startup cost on every trivial step. What knobs do you turn?",
    solution: "Separate the two independent layers. <ul><li>The <b>run launcher</b> decides where a whole run starts — switch to <code>K8sRunLauncher</code> so each run is its own K8s job, isolating the OOM-prone run from the daemon and other runs.</li><li>The <b>executor</b> decides how steps within a run execute — use <code>multiprocess</code> for cheap parallelism on one pod, or <code>k8s_job_executor</code> (pod per step) only for the heavy Spark step that needs its own resources.</li></ul> This tunes isolation and overhead independently instead of one blunt setting. The gotcha: <code>k8s_job_executor</code> on <i>every</i> step pays pod-scheduling latency per step — reserve per-step pods for the genuinely heavy steps and keep light steps in-process/multiprocess.",
    stack: ["Dagster", "Spark"]
  },
  {
    topic: "dagster",
    level: "advanced",
    title: "Debugging a silently stale asset",
    problem: "Analysts report <code>revenue_daily</code> shows yesterday's number two days running, but every run is green and no check failed. Upstream <code>orders_clean</code> is partitioned daily; <code>revenue_daily</code> is not. Nothing errors. Walk from symptom to root cause and fix.",
    solution: "Green runs + stale data usually means the graph is materializing but not <i>seeing</i> new upstream data. Investigate in order: <ul><li>Check the <b>partition status</b> of <code>orders_clean</code> — the latest day's partition may be <i>missing</i> (sensor cursor stuck / late file never dispatched), so the aggregate reads only through the last present partition.</li><li>Confirm <code>revenue_daily</code>'s query isn't pinned to a stale date bound or reading a cached IO-manager output for an unchanged partition key.</li><li>Add a <b>freshness check</b> / AutomationCondition so 'materialized but stale' turns red instead of green.</li></ul> Root cause is typically the un-advanced sensor cursor or a non-partition date bound; fix the cursor and make the un-partitioned aggregate depend on the upstream partition being present. The gotcha: 'run succeeded' is not 'data is fresh' — without a freshness signal, staleness is invisible.",
    stack: ["Dagster", "Snowflake", "dbt"]
  },
  {
    topic: "dagster",
    level: "advanced",
    title: "Idempotent, re-runnable design in both tools",
    problem: "A partial failure mid-pipeline sometimes double-counts revenue after a retry, and a resumed run redoes an expensive 40-minute Spark step that already finished. You need retries and resumes to be <i>safe</i> and <i>cheap</i> in both Dagster and Prefect. What patterns guarantee this?",
    solution: "<b>Dagster:</b> make each asset a pure function of its partition key writing to a partition-scoped location, so a retried partition <i>overwrites</i> (never appends) — deterministic and safe; asset checks gate correctness before downstream consumes. <b>Prefect:</b> make tasks idempotent (upserts/partition-scoped writes) and add <b>caching</b> keyed on inputs so a resume skips the completed Spark step and returns its prior result; pass a run-scoped idempotency key. <ul><li>In both, push heavy compute to the warehouse/cluster with <code>MERGE</code>/overwrite so partial failures are safe to replay.</li></ul> The gotcha: append-style writes or a non-idempotent <code>INSERT</code> make retries additive — the double-count you're seeing is almost always a write that isn't overwrite/MERGE keyed on the partition.",
    stack: ["Dagster", "Prefect", "Spark", "Snowflake"]
  },
  {
    topic: "dagster",
    level: "advanced",
    title: "Migrating Airflow to Dagster without a big-bang cutover",
    problem: "A 300-DAG Airflow install runs the analytics platform. Leadership wants Dagster's lineage/checks but can't freeze development for a months-long rewrite, and some DAGs orchestrate non-data jobs. Design a migration strategy that de-risks the cutover.",
    solution: "Migrate <b>incrementally by value</b>, not big-bang. <ul><li>Start with the dbt/warehouse DAGs: adopt <code>dagster-dbt</code> so the whole dbt project becomes assets in one step — instant lineage + tests-as-checks for the highest-value surface.</li><li>Run Dagster and Airflow side by side; use <code>dagster-airlift</code> to observe existing Airflow DAGs as assets first (observation), then peel tasks into native assets DAG-by-DAG (migration), so lineage appears before code moves.</li><li>Wrap ingestion tasks as Python assets with resources; add partitions where reprocessing matters.</li><li>Leave genuinely non-data imperative jobs on Airflow (or move to Prefect) rather than forcing them into an asset model.</li></ul> The gotcha: don't lift-and-shift each Airflow task into an <code>@op</code> — that reproduces the task-centric blind spot and forfeits the lineage/freshness you're migrating <i>for</i>. Model the assets.",
    stack: ["Dagster", "Airflow", "dbt", "Snowflake"]
  },
  {
    topic: "dagster",
    level: "advanced",
    title: "Backfill concurrency: warehouse cost vs. latency vs. cluster limits",
    problem: "A 2-year daily backfill (730 partitions) of a Spark-then-Snowflake pipeline is urgent for a board deadline. Launched wide-open it saturates the EMR cluster, spikes Snowflake credits past budget, and trips warehouse concurrency limits — some partitions fail and get retried, compounding load. Tune it.",
    solution: "This is a throughput-vs-cost-vs-stability optimization; wide-open is the wrong default. <ul><li>Cap <b>run concurrency</b> and per-asset concurrency (concurrency pools / tags) so at most N partitions execute at once — sized to EMR headroom and Snowflake warehouse concurrency, not to the partition count.</li><li>Right-size the Snowflake warehouse for the backfill window and let it auto-suspend, trading a bigger warehouse for a shorter, predictable spend.</li><li>Order the backfill newest-first if recent data is what the board needs, delivering value before the full range completes.</li><li>Ensure partition writes are idempotent so the inevitable retries don't double-count or compound load.</li></ul> The gotcha: uncapped concurrency doesn't finish faster — it thrashes (queueing, spillage, retries) and can cost more <i>and</i> take longer than a throttled run sized to real cluster/warehouse limits.",
    stack: ["Dagster", "Spark", "Snowflake", "S3"]
  }
);
