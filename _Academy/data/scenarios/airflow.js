window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "airflow",
    level: "beginner",
    title: "Stop the backfill flood on a fresh deploy",
    problem: "You deploy a new <code>@daily</code> DAG with <code>start_date</code> set to Jan 1 two years ago. The moment you unpause it, the scheduler queues 700+ runs and hammers the source MySQL. The team only wants it to run going forward. What's the fix, and when would you want the opposite?",
    solution: "Set <code>catchup=False</code> so the scheduler only creates the latest interval instead of every missed one from <code>start_date</code> to now. This is the default you want for most 'run from here onward' DAGs. You'd keep <code>catchup=True</code> only when you genuinely need to (re)build history — and only if the tasks are <b>idempotent</b> and the source can bear the load. If you later need specific past dates, run a bounded <code>airflow dags backfill -s ... -e ...</code> rather than turning catchup back on.",
    stack: ["Airflow", "Sqoop"]
  },
  {
    topic: "airflow",
    level: "beginner",
    title: "logical_date vs. wall-clock: reading yesterday's data",
    problem: "Your daily job reads <code>/data/{{ ds }}/orders.csv</code>, but analysts complain it processes the <i>wrong</i> day's file. The DAG is <code>@daily</code> and fires at 06:00. You expected <code>{{ ds }}</code> to be today. Why is it 'yesterday', and is that a bug?",
    solution: "It's not a bug. <code>logical_date</code> (and therefore <code>{{ ds }}</code>) is the <b>start of the data interval</b>, not wall-clock run time. A daily run fires <i>after</i> its interval completes so the data is whole — the run executing this morning covers yesterday's interval. That's exactly what you want for batch ETL: you process a completed day. If you truly need calendar-today, use <code>{{ data_interval_end }}</code> or a macro, but 99% of the time templating paths with <code>{{ ds }}</code> is correct.",
    stack: ["Airflow"]
  },
  {
    topic: "airflow",
    level: "beginner",
    title: "Don't push the DataFrame through XCom",
    problem: "A junior returns a 400 MB pandas DataFrame from an <code>@task</code> extract and passes it to the transform task. It works in dev on 10 rows but in prod the scheduler slows to a crawl and the metadata DB bloats. What went wrong and what's the right pattern?",
    solution: "XComs are stored in the <b>metadata DB</b> and are meant for <b>small</b> values — a return value serializes into a Postgres row on every run. Pushing a large DataFrame bloats the DB, slows the scheduler, and can exceed size limits. Pass a <b>pointer</b> instead: the extract task writes Parquet to <code>s3://.../{{ ds }}/</code> and returns the path; the transform reads from that path. Rule of thumb: XComs carry row counts, S3 keys, and small config — never payloads. For medium metadata, configure a custom XCom backend (e.g. S3) so values spill to object storage.",
    stack: ["Airflow", "Spark", "S3"]
  },
  {
    topic: "airflow",
    level: "beginner",
    title: "Idempotent load so retries don't duplicate",
    problem: "A Spark task appends the day's aggregates into a Hive table with <code>INSERT INTO</code>. It failed halfway, Airflow retried it, and now the daily numbers are doubled for that date. How do you make the task safe to retry and backfill?",
    solution: "Make the write <b>idempotent</b>: replace the whole partition instead of appending. Use <code>INSERT OVERWRITE TABLE t PARTITION (dt='{{ ds }}') SELECT ...</code> so a re-run for the same <code>logical_date</code> produces the same result — the partition is atomically replaced, not stacked. Idempotency is the precondition that makes Airflow's retries and backfills safe. <code>INSERT INTO</code> is non-deterministic under retry; partition-overwrite (or a MERGE keyed on the date) is the fix.",
    stack: ["Airflow", "Spark", "Hive"]
  },
  {
    topic: "airflow",
    level: "beginner",
    title: "A sensor is starving your worker slots",
    problem: "You have 16 worker slots. Twelve DAGs each start with a <code>FileSensor</code> that waits up to 6 hours for an upstream file. During the morning wait, real tasks sit queued because sensors occupy the slots. What single setting fixes this?",
    solution: "Switch the sensors to <code>mode='reschedule'</code>. In the default <code>poke</code> mode a sensor <b>holds its worker slot</b> the entire time it polls; in <code>reschedule</code> mode it releases the slot between pokes and Airflow re-queues it at the next <code>poke_interval</code>. For long or numerous waits this frees the pool immediately. Even better for high-scale waiting: use <b>deferrable</b> sensors, which hand off to the async Triggerer and consume no worker slot at all. Reserve <code>poke</code> mode for short (seconds) waits where reschedule overhead isn't worth it.",
    stack: ["Airflow"]
  },
  {
    topic: "airflow",
    level: "beginner",
    title: "SLA didn't kill the runaway task",
    problem: "You set <code>sla=timedelta(hours=1)</code> on a Spark task, expecting Airflow to abort it if it runs long. Instead the task ran 5 hours, blew the budget, and you only got an email. Why didn't the SLA stop it, and what should you have used?",
    solution: "An <b>SLA is an alert, not a kill switch</b>. It records an SLA-miss and fires the SLA-miss callback/email when a task exceeds the expected duration relative to the run's logical date — but it never terminates the task. To actually cap runtime use <code>execution_timeout=timedelta(hours=1)</code>, which kills the task instance; use <code>dagrun_timeout</code> to bound the whole DAG run. Keep the SLA too if you want early warning, but rely on <code>execution_timeout</code> to enforce the ceiling.",
    stack: ["Airflow", "Spark"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "airflow",
    level: "intermediate",
    title: "Sqoop → HDFS → Hive → Spark daily ingest",
    problem: "Each day you must pull the previous day's orders from an operational MySQL DB, land them in HDFS, register a Hive partition, and run a Spark aggregation — the pipeline must be idempotent and backfillable to rebuild any historical date on demand. How do you wire and parameterize it?",
    solution: "One <code>@daily</code> DAG, sequential: <code>sqoop_import</code> (BashOperator) → <code>add_hive_partition</code> (HiveOperator: <code>ALTER TABLE ... ADD IF NOT EXISTS PARTITION</code>) → <code>spark_aggregate</code> (SparkSubmitOperator) → <code>quality_check</code> (SqlSensor) → notify. Every task is parameterized with <code>{{ ds }}</code> via Jinja, and both the Sqoop landing and the Spark write use partition-overwrite semantics keyed on <code>dt='{{ ds }}'</code>. Because each step is idempotent per <code>logical_date</code>, a <code>backfill -s ... -e ...</code> safely rebuilds any range without duplicates. Run Spark in <b>cluster mode</b> so the driver is resilient to the Airflow worker disconnecting.",
    stack: ["Sqoop", "HDFS", "Hive", "Spark", "Airflow"]
  },
  {
    topic: "airflow",
    level: "intermediate",
    title: "Kafka → Spark → warehouse micro-batch with a landing sensor",
    problem: "A streaming Kafka→S3 sink writes hourly partitions of varying completeness. A batch job should transform each hour <i>only once its partition is complete</i>, then load a warehouse table — without the batch layer racing the streaming layer. How do you decouple them?",
    solution: "An <code>@hourly</code> DAG: an <code>S3KeySensor</code> (deferrable, or <code>mode='reschedule'</code>) waits for the <code>_SUCCESS</code> marker of <code>s3://landing/events/{{ ds_nodash }}/{{ ts_nodash }}/</code> → <code>SparkSubmitOperator</code> transforms to Parquet → an idempotent <code>COPY</code> / <code>S3ToRedshiftOperator</code> loads the warehouse → SQL quality checks. The <code>_SUCCESS</code> marker is the contract: the batch side never reads a half-written hour. The sensor cleanly separates the low-latency streaming pipeline from the batch transform, and deferrable mode keeps worker slots free during the wait.",
    stack: ["Kafka", "Spark", "S3", "Airflow", "Snowflake"]
  },
  {
    topic: "airflow",
    level: "intermediate",
    title: "Conditional monthly rollup with branching + the join gotcha",
    problem: "A daily pipeline must <i>additionally</i> run an expensive monthly rollup only on the first of the month, keep the many rollup steps visually grouped, and still mark the DAG successful on the other 30 days when the rollup is skipped. Naively, the final notify task never runs. Why, and how do you fix it?",
    solution: "A <code>@task.branch</code> inspects <code>{{ ds }}</code> and returns <code>monthly.rollup_start</code> on the 1st, else <code>daily_only</code>; the unchosen path is <b>skipped</b>. The monthly steps live in a <code>TaskGroup('monthly')</code> for a clean UI. The gotcha: a downstream join with the default <code>all_success</code> trigger rule sees a <i>skipped</i> parent and is itself skipped — so notify never fires. Set the join's <code>trigger_rule='none_failed_min_one_success'</code> so it runs whether or not the monthly branch executed. Spark does the heavy rollup via <code>SparkSubmitOperator</code>.",
    stack: ["Airflow", "Spark", "Hive"]
  },
  {
    topic: "airflow",
    level: "intermediate",
    title: "Cross-DAG fan-in: Datasets vs. ExternalTaskSensor",
    problem: "Three independent source DAGs (sales, inventory, web-logs) each land a daily dataset on their own schedules. A fourth 'mart' DAG must build a unified table only after <i>all three</i> finish — but you don't want it polling or guessing timing. What are your options and which is best?",
    solution: "Prefer <b>Airflow Datasets</b> (data-aware scheduling): each source declares <code>outlets=[Dataset('s3://.../sales')]</code> etc., and the mart uses <code>schedule=[sales_ds, inv_ds, web_ds]</code> so it fires automatically once all three update — no polling, no fragile date math. The alternative, three <code>ExternalTaskSensor</code>s, works but is brittle: you must align <code>execution_delta</code>/<code>execution_date_fn</code> because the source DAGs run on different schedules, and sensors consume resources while waiting. Use ExternalTaskSensor only when the sources predate Datasets or you need to wait on a specific <i>task</i>, not a dataset. The mart build itself stays idempotent per <code>{{ ds }}</code>.",
    stack: ["Airflow", "Spark", "S3", "Snowflake"]
  },
  {
    topic: "airflow",
    level: "intermediate",
    title: "Dynamic task mapping over an unknown number of files",
    problem: "An upstream drop contains between 1 and 5,000 files per day, and you want one transform task per file for parallelism and per-file retry granularity. You can't know the count at author time. Do you write a Python loop that generates tasks, or something else?",
    solution: "Use <b>dynamic task mapping</b> (<code>.expand()</code>, Airflow 2.3+), not a parse-time loop. A <code>list_files</code> task returns the list of keys; <code>transform.expand(key=list_files())</code> fans out one mapped instance per file <i>at runtime</i>. This gives independent retries and clean parallelism without regenerating the DAG structure each time the count changes. A parse-time Python loop would force a re-parse whenever the file set changes and can't react to runtime data. Cap blast radius with <code>max_active_tis_per_dag</code> or a <b>pool</b> so 5,000 files don't overwhelm the source; keep the mapped list itself small enough to live in XCom (pass keys, not contents).",
    stack: ["Airflow", "Spark", "S3"]
  },
  {
    topic: "airflow",
    level: "intermediate",
    title: "Celery vs. Kubernetes executor for a spiky workload",
    problem: "Your platform runs a steady stream of small SQL tasks all day, plus a nightly burst of heavy Spark-submit and ML tasks that each need very different CPU/memory. You must choose one executor. Celery or Kubernetes — and why?",
    solution: "Neither is universally right; match it to the shape. <b>Celery</b> keeps a standing worker pool: low per-task startup latency (great for thousands of tiny SQL tasks) but idle cost and a broker to maintain, and every worker must be sized for the biggest task. <b>Kubernetes</b> launches one pod per task: perfect isolation, <b>per-task</b> CPU/memory requests (ideal for the heterogeneous nightly burst), and scale-to-zero — at the cost of pod startup latency per task. For this mixed profile many teams run the <b>CeleryKubernetes</b> hybrid (or route tasks via <code>queue</code>/<code>executor_config</code>): Celery for the high-frequency small tasks, K8s pods for the heavy, resource-varied ones. If forced to pick one, Kubernetes wins when right-sizing and isolation dominate; Celery wins when task startup latency and count dominate.",
    stack: ["Airflow", "Kubernetes", "Spark"]
  },
  {
    topic: "airflow",
    level: "intermediate",
    title: "Great Expectations gate between transform and publish",
    problem: "A dbt-built staging table feeds a customer-facing mart. Occasionally a bad source load produces nulls in a NOT-NULL business key or a 10x row-count drop, and it silently reaches production. You want the pipeline to <i>stop</i> before publishing bad data. How do you insert a quality gate?",
    solution: "Add a <b>Great Expectations</b> validation task <i>between</i> the dbt build and the publish/swap step, wired so a failed expectation suite fails the task and blocks downstream. Define expectations for the invariants that matter: <code>expect_column_values_to_not_be_null</code> on the key, <code>expect_table_row_count_to_be_between</code> to catch volume anomalies, uniqueness on the primary key. On failure, the publish task (default <code>all_success</code>) simply won't run, and <code>on_failure_callback</code> alerts the team. Design the publish as a <b>blue/green swap</b> (build to a shadow table, then atomically rename) so the gate protects the live table and a failed run leaves prod untouched. GE checks the data content; dbt tests are cheaper for basic schema/uniqueness — use both, GE for the richer distributional checks.",
    stack: ["Airflow", "dbt", "Great Expectations", "Snowflake"]
  },
  {
    topic: "airflow",
    level: "intermediate",
    title: "Snowflake warehouse concurrency: don't melt the credits",
    problem: "Twenty daily DAGs each submit heavy Snowflake transforms in the same window. They all hit one virtual warehouse, queries queue, some spill, and credit burn spikes. You can't resize the warehouse without cost review. How do you throttle from Airflow?",
    solution: "Use an Airflow <b>Pool</b> to cap concurrent Snowflake tasks: create a pool with N slots sized to what the warehouse handles cleanly, and assign every Snowflake operator <code>pool='snowflake_wh'</code> (with <code>pool_slots</code> for heavier queries). This bounds concurrency <i>across all DAGs</i>, not just within one, which <code>max_active_tasks</code> can't do. Combine with per-DAG <code>max_active_runs=1</code> to stop a slow day from stacking runs. Longer term, route classes of jobs to separate warehouses (or a multi-cluster auto-suspend warehouse) so interactive and batch don't contend — but the Pool is the immediate, cost-free lever. Pass credentials via a Snowflake <b>Connection</b>, never inline.",
    stack: ["Airflow", "Snowflake", "dbt"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "airflow",
    level: "advanced",
    title: "Backfill 10 failed days without re-running the world",
    problem: "A DAG's <code>transform</code> task had a bug and produced wrong output for 10 days; everything upstream (extract) and downstream (load) is fine and expensive to recompute. You need to fix only the affected task across the range, re-flow its downstream, and touch nothing else. How, and what makes it safe?",
    solution: "Don't re-run whole DAGs. <b>Clear</b> just the affected task and its downstream over the range: <code>airflow tasks clear -s 2026-06-01 -e 2026-06-10 -t 'transform' --downstream my_dag</code> (or select in the grid and Clear). Cleared instances go back to <code>scheduled</code> and re-run; the expensive, correct extract stays put. This is only safe because the tasks are <b>idempotent</b> (partition-overwrite keyed on <code>{{ ds }}</code>) — otherwise re-running would duplicate. Watch <code>depends_on_past</code>/<code>wait_for_downstream</code>: if set, clears must proceed in date order. Bound concurrency during the catch-up with <code>max_active_runs</code> so the backfill doesn't starve live schedules.",
    stack: ["Airflow", "Spark", "Hive"]
  },
  {
    topic: "airflow",
    level: "advanced",
    title: "The scheduler got slow: DAGs parse on every heartbeat",
    problem: "After a team added 200 dynamically-generated DAGs, the whole scheduler slowed: task start latency climbed to minutes and the metadata DB CPU spiked. You find each DAG file calls <code>Variable.get()</code> and queries a config API at module top level. What's happening and how do you fix it?",
    solution: "DAG files are re-parsed frequently by the scheduler (every <code>dag_dir_list_interval</code> / processor loop). Any <b>top-level</b> code — <code>Variable.get()</code>, DB queries, API calls — runs on <i>every parse</i>, multiplying metadata-DB hits and external latency across all 200 files, which slows parsing and delays task scheduling. Fixes: (1) move all such reads <i>inside</i> tasks or into Jinja templates (rendered at run time, not parse time); (2) consolidate many Variables into one JSON Variable to cut DB round-trips; (3) for dynamic DAGs, generate from a cheap static source or precompute and cache, and raise <code>min_file_process_interval</code>. The principle: <b>keep top-level DAG code cheap and side-effect-free</b> — it's hot-path parsing, not runtime.",
    stack: ["Airflow", "dbt"]
  },
  {
    topic: "airflow",
    level: "advanced",
    title: "Tasks stuck in 'queued', workers idle — diagnose the deadlock",
    problem: "Half your task instances sit in <code>queued</code> for 20+ minutes while Celery workers show spare capacity and the cluster isn't CPU-bound. No errors in task logs (there are no logs — they never started). Walk through the likely root causes and how you'd confirm each.",
    solution: "Tasks in <code>queued</code> with idle workers means the <b>constraint is a limit, not capacity</b>. Check, in order: (1) <b>Pools</b> — a small pool assigned to those tasks caps concurrency regardless of free workers; inspect Admin → Pools for exhausted slots. (2) Global <code>parallelism</code> and per-DAG <code>max_active_tasks</code>/<code>max_active_runs</code> — the cluster-wide or DAG-level ceiling is hit. (3) Queue routing mismatch — tasks target a Celery <code>queue</code> no running worker subscribes to, so nothing pulls them. (4) Scheduler throughput — a slow-parsing DAG folder or undersized <code>scheduler.max_dagruns_per_loop</code> starves enqueueing. (5) Stuck/orphaned tasks holding slots after a worker crash. Confirm via the Pools page, the scheduler logs, and <code>celery inspect active</code>. The tell 'workers idle + queued' almost always points at Pools or queue routing, not resources.",
    stack: ["Airflow", "Kubernetes"]
  },
  {
    topic: "airflow",
    level: "advanced",
    title: "Idempotent, exactly-once load into Snowflake under retries",
    problem: "A task loads a day's Parquet into a Snowflake fact table. It occasionally gets retried mid-load (network blip after some files committed), and the DAG can also be backfilled. You must guarantee no duplicates and no gaps for any <code>{{ ds }}</code>, even across retries and re-runs. What load pattern do you use?",
    solution: "Make the load a single <b>atomic, idempotent</b> operation scoped to the date. Best options: (a) load into a per-date <b>staging</b> table, then <code>MERGE</code> into the fact keyed on the business key + <code>dt</code> so re-applies are no-ops; or (b) <code>DELETE WHERE dt='{{ ds }}'</code> then <code>INSERT</code>, wrapped in one transaction so a mid-load retry never leaves partial rows — Snowflake's transactional DDL/DML makes the delete+insert all-or-nothing. Prefer partition-style overwrite semantics over <code>COPY INTO</code> append, because <code>COPY</code> with load-history dedupe can be defeated by re-staged files. Use a deterministic file set per <code>{{ ds }}</code> so a backfill reproduces exactly. The invariant: the load's effect must be a pure function of <code>{{ ds }}</code>, independent of how many times it runs.",
    stack: ["Airflow", "Snowflake", "Spark"]
  },
  {
    topic: "airflow",
    level: "advanced",
    title: "Dynamic DAGs from a table: elegance vs. a self-inflicted outage",
    problem: "A platform generates one DAG per client (currently 400) by looping over a metadata table at parse time. Onboarding a client is a row insert. But parsing is now slow, a bad row once broke <i>all</i> DAG parsing, and clients share schedules causing thundering-herd load on the warehouse at midnight. How do you keep the dynamism but fix the failure modes?",
    solution: "Dynamic DAG generation is fine; the failure modes come from <i>how</i>. Fixes: (1) <b>Isolate generation</b> — read the metadata once, cheaply (a cached snapshot/JSON, not a live DB query per file), and wrap per-client generation in try/except so one malformed row skips that client instead of crashing the whole DagFileProcessor. (2) <b>Stagger schedules</b> — hash the client id into the cron minute/hour (or add jitter) to break the midnight thundering herd on the warehouse; cap total concurrency with a shared <b>Pool</b> and <code>max_active_runs</code>. (3) Keep top-level code side-effect-free and raise <code>min_file_process_interval</code> so 400 files don't reparse constantly. (4) Consider one parameterized DAG with <b>dynamic task mapping</b> over clients instead of 400 separate DAG objects, if per-client isolation of history isn't required — far cheaper to parse. The theme: generation must be cheap, fault-isolated, and load-aware.",
    stack: ["Airflow", "Snowflake", "dbt"]
  },
  {
    topic: "airflow",
    level: "advanced",
    title: "Deferrable sensors save the cluster from a sensor storm",
    problem: "300 hourly DAGs each begin with a sensor waiting on an external partition that can take 0–3 hours to appear. Even in <code>reschedule</code> mode the churn of re-queuing and re-poking thousands of sensor instances is straining the scheduler and metadata DB, and worker slots still flicker. Data volume and SLAs are tight. What's the scalable design?",
    solution: "Move to <b>deferrable</b> sensors/operators backed by the <b>Triggerer</b>. Instead of re-queuing a worker task every poke, a deferrable sensor yields a <i>trigger</i> that runs in a single async event loop; the task instance goes to <code>deferred</code> and consumes <b>no worker slot</b> and far fewer DB writes than thousands of reschedule cycles. This scales to hundreds/thousands of concurrent waits on one Triggerer process. Combine with a sane <code>poke_interval</code>/timeout and an <code>execution_timeout</code> so a partition that never lands fails cleanly rather than waiting forever. Where a native deferrable operator exists (e.g. deferrable <code>S3KeySensor</code>, external-task, time sensors), prefer it; reschedule mode remains fine for a handful of waits but doesn't scale to a sensor storm. Also verify the wait target exposes a completion marker (e.g. <code>_SUCCESS</code>) so you're not racing a half-written partition.",
    stack: ["Airflow", "Kafka", "S3", "Spark"]
  }
);
