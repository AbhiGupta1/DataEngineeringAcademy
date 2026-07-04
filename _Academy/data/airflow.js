window.TOPICS = window.TOPICS || [];
window.TOPICS.push({
  id: "airflow",
  name: "Apache Airflow",
  icon: "🌀",
  color: "#017CEE",
  tagline: "Orchestrate data pipelines as code — schedule, run, retry, and monitor DAGs of tasks.",
  sections: [
    {
      title: "What Airflow Is",
      body: "<b>Apache Airflow</b> is an open-source platform to <b>author, schedule, and monitor workflows as code</b>. Every pipeline is a Python script defining a <b>DAG</b> (Directed Acyclic Graph) of tasks. Airflow is an <b>orchestrator</b>, not a data engine — it tells Spark/Hive/Sqoop/warehouses <i>what</i> to run and <i>when</i>, tracks state, retries failures, and exposes a rich web UI.<br>It orchestrates ETL but shouldn't push large data <i>through</i> the scheduler — delegate heavy work to the cluster."
    },
    {
      title: "DAGs, Tasks & Operators",
      body: "A <b>DAG</b> is the workflow (acyclic = always terminates). A <b>Task</b> is one node; a <b>Task Instance</b> is one run of it for a <code>logical_date</code>. An <b>Operator</b> is a template for what a task does. Four families: <b>Action</b> (BashOperator, PythonOperator, SparkSubmitOperator), <b>Transfer</b> (move data between systems), <b>Sensor</b> (wait for a condition), and <b>deferrable</b> (async waiting).",
      code: { lang: "python", src: "extract >> transform >> load     # a then b then c\nstart >> [taskA, taskB] >> end   # fan-out then fan-in\ntask_1.set_downstream(task_2)    # explicit method form\nchain(task_1, task_2, task_3)    # chain() helper for sequences" }
    },
    {
      title: "TaskFlow API (@dag / @task)",
      body: "Introduced in Airflow 2.0, the <b>TaskFlow API</b> lets you write plain Python functions decorated with <code>@task</code>. Return values are automatically passed as <b>XComs</b> and dependencies are inferred from function calls — far less boilerplate than classic operators.",
      code: { lang: "python", src: "from airflow.decorators import dag, task\nimport pendulum\n\n@dag(schedule=\"0 6 * * *\",\n     start_date=pendulum.datetime(2024,1,1,tz=\"UTC\"),\n     catchup=False, tags=[\"etl\"])\ndef etl_pipeline():\n    @task\n    def extract(): return {\"path\": \"s3://raw/2024-01-01/\"}\n    @task\n    def transform(m): return 12345      # row count\n    @task\n    def load(n): print(f\"loaded {n} rows\")\n    load(transform(extract()))          # deps inferred\n\netl_pipeline()" }
    },
    {
      title: "Classic Style (Operators + >>)",
      body: "The classic style instantiates operator objects and wires dependencies with the bit-shift operators <code>>></code> (downstream) and <code><<</code> (upstream). Templatable fields support Jinja like <code>{{ ds }}</code> (the logical date).",
      code: { lang: "python", src: "from airflow import DAG\nfrom airflow.operators.bash import BashOperator\nfrom airflow.sensors.filesystem import FileSensor\nimport pendulum\n\nwith DAG(\"etl_classic\", schedule=\"@daily\",\n         start_date=pendulum.datetime(2024,1,1,tz=\"UTC\"),\n         catchup=False,\n         default_args={\"retries\":3}) as dag:\n    wait = FileSensor(task_id=\"wait\",\n        filepath=\"/in/{{ ds }}/orders.csv\",\n        poke_interval=60, mode=\"reschedule\")\n    load = BashOperator(task_id=\"load\",\n        bash_command=\"hdfs dfs -put /in/{{ ds }} /raw/{{ ds }}/\")\n    wait >> load" }
    },
    {
      title: "Architecture & Components",
      body: "Core pieces: <b>Webserver</b> (UI), <b>Scheduler</b> (the brain — parses DAGs, creates runs & task instances), <b>Executor + Workers</b> (run tasks), <b>Metadata DB</b> (Postgres/MySQL — single source of truth for all state, connections, variables, XComs), <b>Triggerer</b> (async deferrable operators), and the <b>DAG files</b> directory.<br>The scheduler enqueues ready tasks to the executor, which places them on workers that call out to Spark/Hive/S3/etc."
    },
    {
      title: "Executors",
      body: "<ul><li><b>Sequential</b> — one task at a time (SQLite), debug only.</li><li><b>Local</b> — parallel subprocesses on one host.</li><li><b>Celery</b> — distributed workers pulling from a Redis/RabbitMQ broker; standing pool, fast startup.</li><li><b>Kubernetes</b> — one <b>pod per task</b>: isolation, per-task resources, scale to zero, no broker.</li></ul>Celery = standing pool (idle cost); Kubernetes = ephemeral pods (startup latency, perfect isolation)."
    },
    {
      title: "XComs, Hooks, Connections & Variables",
      body: "<b>XComs</b> ('cross-communication') pass <b>small</b> values between tasks via the metadata DB — pass pointers (paths), not payloads. A <b>Connection</b> stores encrypted host/creds referenced by <code>conn_id</code>; a <b>Hook</b> (S3Hook, PostgresHook) is the client that uses it. A <b>Variable</b> is global config (<code>Variable.get('key')</code>) — consolidate many into one JSON to reduce DB hits, and never read at DAG top-level.",
      code: { lang: "python", src: "ti.xcom_push(key=\"cnt\", value=42)\nn = ti.xcom_pull(task_ids=\"transform\", key=\"cnt\")\n\nfrom airflow.models import Variable\ncfg = Variable.get(\"cfg\", deserialize_json=True)" }
    },
    {
      title: "Scheduling, Catchup & Backfill",
      body: "Schedule with <code>@daily</code>, cron <code>0 6 * * *</code>, <code>timedelta</code>, or a custom <b>Timetable</b>. The <code>logical_date</code> is the <b>start of the data interval</b>, not wall clock — a daily run fires after the interval completes.<br><b>Catchup</b> (auto): scheduler fills every missed interval from <code>start_date</code> to now — set <code>catchup=False</code> to avoid a flood. <b>Backfill</b> (manual): re-run a past range via CLI. Both rely on <b>idempotency</b>.",
      code: { lang: "bash", src: "airflow dags backfill -s 2024-01-01 -e 2024-01-10 my_dag\nairflow tasks clear -s 2024-01-01 -e 2024-01-10 -t transform my_dag" }
    },
    {
      title: "Branching, TaskGroups & Sensors",
      body: "<b>Branching</b>: <code>@task.branch</code> / BranchPythonOperator returns the task_id(s) to run; the rest are <b>skipped</b>. A downstream join then needs <code>trigger_rule='none_failed_min_one_success'</code>. <b>TaskGroups</b> group tasks in the UI (modern replacement for deprecated SubDAGs). <b>Sensors</b> wait for conditions; use <code>mode='reschedule'</code> or deferrable sensors to free worker slots. <b>ExternalTaskSensor</b> = cross-DAG dependency.",
      code: { lang: "python", src: "@task.branch\ndef choose(**ctx):\n    return \"monthly\" if ctx[\"ds\"].endswith(\"01\") else \"daily\"" }
    },
    {
      title: "Retries, SLAs & Idempotency",
      body: "<b>Retries</b>: <code>retries</code>, <code>retry_delay</code>, <code>retry_exponential_backoff</code>. An <b>SLA</b> (<code>sla=timedelta(...)</code>) is an <i>alert</i> if a task runs late — it does <b>not</b> kill the task; use <code>execution_timeout</code> to kill, <code>dagrun_timeout</code> for the DAG. <b>Idempotency</b>: a task re-run for the same <code>logical_date</code> gives the same result — use <code>INSERT OVERWRITE ... PARTITION(dt='{{ ds }}')</code> so retries/backfills never duplicate."
    },
    {
      title: "Concurrency & Trigger Rules",
      body: "Control parallelism with global <code>parallelism</code>, <code>max_active_runs</code> (per DAG), <code>max_active_tasks</code>, per-task <code>pool</code> + <code>pool_slots</code>, and <code>max_active_tis_per_dag</code>. <b>Pools</b> cap concurrent access to a shared resource. <b>Trigger rules</b>: <code>all_success</code> (default), <code>all_done</code>, <code>one_failed</code>, <code>one_success</code>, <code>none_failed</code>, <code>none_failed_min_one_success</code>, <code>all_skipped</code>, <code>always</code>."
    },
    {
      title: "Orchestrating Spark / Hive / Sqoop / Kafka",
      body: "Airflow coordinates the whole batch pipeline while the cluster does the work. <b>SparkSubmitOperator</b> runs spark-submit; <b>SparkJDBCOperator</b> moves data to/from JDBC; <b>SparkSqlOperator</b> runs Spark SQL. Use <b>cluster mode</b> in prod (driver runs in the cluster). Sqoop imports via BashOperator, Hive partitions via HiveOperator, Kafka landing detected via S3/File sensors. <b>Datasets</b> enable data-aware cross-DAG scheduling.",
      code: { lang: "python", src: "from airflow.providers.apache.spark.operators.spark_submit \\\n    import SparkSubmitOperator\nSparkSubmitOperator(task_id=\"spark\",\n    application=\"/jobs/transform.py\", conn_id=\"spark_default\",\n    conf={\"spark.executor.instances\":\"10\"},\n    application_args=[\"--date\",\"{{ ds }}\"])" }
    }
  ],
  flashcards: [
    { front: "Apache Airflow (one line)", back: "Open-source platform to author, schedule & monitor workflows as code (Python DAGs). An orchestrator, not a data engine." },
    { front: "DAG", back: "Directed Acyclic Graph — the workflow: tasks + directional dependencies, no cycles (so it always terminates)." },
    { front: "Operator vs Task vs Task Instance", back: "Operator = template for what to do; Task = a parameterized instance in a DAG; Task Instance = one run of that task for a logical_date." },
    { front: "Operator families", back: "Action (do work), Transfer (move data), Sensor (wait for a condition), plus deferrable/async variants." },
    { front: "Scheduler", back: "The brain: parses DAG files, evaluates schedules, creates DAG runs & task instances, hands ready tasks to the executor." },
    { front: "Metadata DB", back: "Postgres/MySQL storing all DAG/run/task state, connections, variables and XComs. Single source of truth." },
    { front: "Executors", back: "Sequential (debug), Local (one host, parallel), Celery (broker + worker pool), Kubernetes (one pod per task)." },
    { front: "Celery vs Kubernetes executor", back: "Celery = standing worker pool + broker (fast startup, idle cost). K8s = ephemeral pod per task (isolation, scale-to-zero, startup latency)." },
    { front: "XCom", back: "Cross-communication: small values passed between tasks via the metadata DB. Pass pointers (paths), not big payloads." },
    { front: "Hook vs Connection vs Variable", back: "Connection = stored creds (conn_id); Hook = client that uses it (S3Hook); Variable = global config value." },
    { front: "logical_date / execution_date", back: "The START of the data interval (not wall clock). A daily run fires after its interval completes so data is whole." },
    { front: "Catchup", back: "DAG-level auto behavior: scheduler creates a run for every missed interval from start_date to now. catchup=False avoids the flood." },
    { front: "Backfill", back: "Manual CLI run of a DAG over an explicit past date range: airflow dags backfill -s ... -e ... my_dag." },
    { front: "Idempotency", back: "Re-running a task for the same logical_date yields the same result. Use INSERT OVERWRITE PARTITION so retries/backfills don't duplicate." },
    { front: "SLA vs execution_timeout", back: "SLA = alert if a task is late (doesn't kill it). execution_timeout = actually kills the task; dagrun_timeout kills the DAG run." },
    { front: "Branching join gotcha", back: "@task.branch skips non-chosen paths; a downstream join needs trigger_rule='none_failed_min_one_success' to still run." },
    { front: "TaskGroup", back: "UI/logical grouping of tasks; modern replacement for the deprecated SubDAG (no extra scheduling overhead)." },
    { front: "Sensor mode='reschedule'", back: "Releases the worker slot between pokes (vs poke mode holding it) — better for long waits. Deferrable sensors are fully async via the Triggerer." },
    { front: "ExternalTaskSensor", back: "Waits for a task/DAG in another DAG to reach a state for a matching date — enables cross-DAG dependencies." },
    { front: "Dynamic task mapping (.expand)", back: "Airflow 2.3+ feature to fan out tasks at runtime based on upstream output, e.g. process one mapped task per file." },
    { front: "Jinja / macros", back: "Templatable fields support {{ ds }}, {{ ds_nodash }}, {{ ti.xcom_pull(...) }}, {{ var.value.x }}, macros.ds_add — rendered at run time." },
    { front: "Datasets (data-aware scheduling)", back: "A DAG declares outlets=[Dataset(...)]; a consumer DAG uses schedule=[dataset] to run automatically when the dataset updates." },
    { front: "on_failure_callback / on_success_callback", back: "Operator/DAG params that fire a Python function on failure or success — used to alert PagerDuty/Slack or log to a DB for faster triage." },
    { front: "airflow dags test", back: "Runs a whole DAG for a date locally without scheduler/DB state — the fastest way to validate a DAG before shipping. Companion: airflow tasks test for one task." }
  ],
  quiz: [
    { q: "What is Apache Airflow primarily?", options: ["A distributed data-processing engine like Spark", "A workflow orchestrator (workflows as code)", "A message broker", "A columnar database"], answer: 1, explain: "Airflow orchestrates workflows defined as Python DAGs; it triggers other systems rather than processing large data itself." },
    { q: "What does DAG stand for?", options: ["Distributed Aggregation Graph", "Directed Acyclic Graph", "Dynamic Automated Grid", "Data Access Gateway"], answer: 1, explain: "A Directed Acyclic Graph of tasks with no cycles, so execution always terminates." },
    { q: "Which executor runs one pod per task?", options: ["Sequential", "Local", "Celery", "Kubernetes"], answer: 3, explain: "The KubernetesExecutor launches a fresh pod per task for isolation, per-task resources and scale-to-zero." },
    { q: "What are XComs best used for?", options: ["Storing large datasets between tasks", "Passing small messages/pointers between tasks", "Scheduling DAG runs", "Storing connection credentials"], answer: 1, explain: "XComs travel through the metadata DB, so keep them tiny — pass a path/row-count, not the data itself." },
    { q: "What does the logical_date (execution_date) represent?", options: ["The wall-clock time the task ran", "The start of the data interval being processed", "The DAG's creation date", "The retry timestamp"], answer: 1, explain: "It's the start of the data interval; a daily run fires after that interval completes so its data is whole." },
    { q: "Which setting stops Airflow from scheduling all missed intervals on deploy?", options: ["retries=0", "catchup=False", "max_active_runs=1", "depends_on_past=True"], answer: 1, explain: "catchup=False makes the scheduler only run the latest interval instead of every missed one since start_date." },
    { q: "An SLA in Airflow will...", options: ["Kill the task if it runs too long", "Record an SLA miss and fire alerts, but not kill the task", "Retry the task automatically", "Pause the whole DAG"], answer: 1, explain: "SLA is an alert on lateness. To kill a task use execution_timeout; for the DAG use dagrun_timeout." },
    { q: "After @task.branch skips some paths, a downstream join task usually needs which trigger rule?", options: ["all_success", "all_failed", "none_failed_min_one_success", "always"], answer: 2, explain: "With skipped parents, all_success would block the join, so none_failed_min_one_success lets it run." },
    { q: "Which stores encrypted credentials referenced by a conn_id?", options: ["Variable", "XCom", "Connection", "Pool"], answer: 2, explain: "Connections hold host/login/password/extra; Hooks use them to talk to external systems." },
    { q: "What is the modern replacement for the deprecated SubDAG?", options: ["Sensor", "TaskGroup", "Pool", "Trigger rule"], answer: 1, explain: "TaskGroups group tasks visually/logically without SubDAGs' separate scheduling overhead." },
    { q: "How do you make a long-waiting sensor free its worker slot?", options: ["Set retries high", "Use mode='reschedule' or a deferrable sensor", "Increase poke_interval only", "Use trigger_rule='always'"], answer: 1, explain: "reschedule mode releases the slot between pokes; deferrable sensors wait fully async via the Triggerer." },
    { q: "Why is idempotency important in Airflow tasks?", options: ["It speeds up the scheduler", "It makes retries and backfills safe (no duplicate data)", "It reduces XCom size", "It enables branching"], answer: 1, explain: "Re-running for the same logical_date must yield the same result; use INSERT OVERWRITE PARTITION patterns." },
    { q: "Which component is the single source of truth for all state?", options: ["Webserver", "Metadata database", "Triggerer", "DAG folder"], answer: 1, explain: "The metadata DB (Postgres/MySQL) stores all DAG/run/task state, connections, variables and XComs." },
    { q: "In Spark, cluster mode means the driver runs...", options: ["On the Airflow worker that submitted", "Inside the cluster (e.g. a YARN/K8s container)", "On the metadata DB host", "On the webserver"], answer: 1, explain: "Cluster mode runs the driver in the cluster (resilient, prod); client mode runs it where you submit." },
    { q: "Which operator family WAITS for a condition?", options: ["Action operators", "Transfer operators", "Sensors", "Hooks"], answer: 2, explain: "Sensors (FileSensor, S3KeySensor, ExternalTaskSensor) poll/wait until a condition is met." }
  ],
  qa: [
    { level: "basic", q: "What is Apache Airflow?", a: "An open-source platform to author, schedule and monitor workflows as code. Workflows are Python-defined DAGs of tasks; Airflow schedules them, tracks state, retries failures and provides a web UI. It's an orchestrator, not a data engine." },
    { level: "basic", q: "Is Airflow an ETL tool?", a: "Not strictly. It orchestrates ETL/ELT by triggering other tools but isn't built to process large data itself. Heavy transformation belongs in Spark/Hive/SQL; Airflow coordinates the steps." },
    { level: "basic", q: "What is a DAG?", a: "A Directed Acyclic Graph — the workflow definition. Nodes are tasks, edges are dependencies, and there are no cycles so execution always terminates." },
    { level: "basic", q: "Task vs Operator?", a: "An Operator is a reusable template describing what to do (e.g. BashOperator). A Task is a specific instance of an operator in a DAG. A Task Instance is one run of that task for a given logical date." },
    { level: "basic", q: "What are the components of Airflow's architecture?", a: "Webserver (UI), Scheduler (brain), Executor + Workers (run tasks), Metadata DB (state), Triggerer (async deferrables) and the DAG files directory." },
    { level: "basic", q: "How do you set task dependencies?", a: "With bit-shift operators: a >> b (a then b), b << a (equivalent), and lists for fan-out/in: start >> [a,b] >> end. In TaskFlow, dependencies come from function-call wiring.", code: { lang: "python", src: "start >> [taskA, taskB] >> end" } },
    { level: "basic", q: "What is the metadata database?", a: "A relational DB (Postgres/MySQL in prod, SQLite local) storing all DAG/run/task state, connections, variables and XComs. It is the single source of truth." },
    { level: "basic", q: "How do you test a DAG after writing it?", a: "Run it locally: airflow dags test my_dag 2024-01-01 (whole DAG, no scheduler state) or airflow tasks test my_dag my_task 2024-01-01 (single task). Then trigger in a local UI and watch the grid view. Also write pytest unit tests against config/callables — an untested DAG isn't production-ready.", code: { lang: "bash", src: "airflow dags test my_dag 2024-01-01\nairflow tasks test my_dag extract 2024-01-01" } },
    { level: "intermediate", q: "How do you triage and handle DAG failures?", a: "A failure shows as a red square in the grid view; open the task logs to find the exception, fix the code/config, and re-run by clearing the task state. For flaky tasks use retries + retry_delay. For alerting, wire on_failure_callback / on_success_callback to notify PagerDuty/Slack or record to a DB." },
    { level: "advanced", q: "How do you deploy Airflow to production?", a: "Managed cloud (AWS MWAA, GCP Composer, Azure), self-managed on Kubernetes (full control, more ops), or Astronomer/Astro (the leading managed Airflow PaaS with CLI, RBAC, and in-place upgrades). Local/dev runs fine on Docker Compose or the Astro CLI." },
    { level: "intermediate", q: "What are the Executors and how do they differ?", a: "Sequential (one task, SQLite, debug), Local (parallel on one host), Celery (distributed workers via a Redis/RabbitMQ broker), Kubernetes (one pod per task). Celery keeps a standing pool; Kubernetes creates ephemeral per-task pods." },
    { level: "intermediate", q: "What are Local Executor types?", a: "The LocalExecutor runs tasks as parallel subprocesses on the scheduler host. It has an unlimited mode (one subprocess per queued task, bounded by parallelism) and a limited mode (a fixed pool of persistent worker subprocesses)." },
    { level: "intermediate", q: "What is a Celery Executor?", a: "A distributed executor where the scheduler enqueues tasks onto a broker (Redis/RabbitMQ) and a pool of Celery workers pulls and runs them. Scales horizontally by adding workers, with a result backend for status." },
    { level: "intermediate", q: "How is the Kubernetes Executor different from Celery?", a: "Kubernetes launches a new pod per task (perfect isolation, per-task CPU/memory, scale to zero, no broker) whereas Celery uses a long-running worker pool (lower startup latency but idle cost and broker maintenance)." },
    { level: "intermediate", q: "What are XComs and their purpose?", a: "Cross-communication: a mechanism to pass small values between tasks via the metadata DB (xcom_push/xcom_pull; return values in TaskFlow). Keep them tiny — pass pointers (paths), not big data." },
    { level: "intermediate", q: "What are Variables (Variable class)?", a: "Global key/value config in the metadata DB, read with Variable.get('key') (JSON with deserialize_json=True). Good for tunables/flags. Avoid reading at DAG top-level (parsed on every scan) — read inside tasks or via Jinja.", code: { lang: "python", src: "cfg = Variable.get(\"cfg\", deserialize_json=True)" } },
    { level: "intermediate", q: "How does Airflow talk to third-party systems (S3, Postgres, MySQL)?", a: "Via Hooks that use Connections. A Connection stores encrypted host/login/password/extra (by conn_id); a Hook (S3Hook, PostgresHook) is the client that uses it. Operators call hooks internally." },
    { level: "intermediate", q: "What states can a Task Instance be in?", a: "none → scheduled → queued → running → success/failed, plus up_for_retry, up_for_reschedule, upstream_failed, skipped, removed, deferred. Ideal flow: scheduled → queued → running → success." },
    { level: "intermediate", q: "What is the TaskFlow API and why is it helpful?", a: "A decorator-based style (@dag, @task) from Airflow 2.0. You write plain Python functions; passing return values auto-wires XComs and dependencies. It removes boilerplate and makes DAGs read like normal code." },
    { level: "intermediate", q: "What are the limitations of the TaskFlow API?", a: "It's ideal for Python callables; mixing with classic operators or cross-DAG deps is awkward. XCom-passed objects must be serializable and small, and very complex control flow can be clearer with explicit operators." },
    { level: "intermediate", q: "What is branching and the join gotcha?", a: "BranchPythonOperator / @task.branch returns the task_id(s) to execute; others are skipped. A downstream join then has skipped parents, so it needs trigger_rule='none_failed_min_one_success' to still run." },
    { level: "intermediate", q: "What are TaskGroups?", a: "A UI/logical grouping of related tasks — the modern replacement for deprecated SubDAGs. They declutter large DAGs without the scheduling overhead SubDAGs incurred." },
    { level: "intermediate", q: "What are Sensors and mode='reschedule'?", a: "Operators that wait for a condition (file, partition, time, external task). In poke mode they hold a worker slot while polling; in reschedule mode they release it between pokes. Deferrable sensors wait fully async via the Triggerer." },
    { level: "intermediate", q: "Explain the ExternalTaskSensor.", a: "A sensor that waits for a task (or DAG) in another DAG to reach a state (default success) for a matching execution date, enabling cross-DAG dependencies. Align execution_delta / execution_date_fn so dates line up." },
    { level: "advanced", q: "What is catchup and how does it relate to backfill?", a: "Catchup (DAG-level) auto-creates a run for every missed interval from start_date to now when the DAG is enabled. Backfill is a manual CLI run over an explicit date range. Both rely on idempotent tasks. Set catchup=False to avoid a flood.", code: { lang: "bash", src: "airflow dags backfill -s 2024-01-01 -e 2024-01-10 my_dag" } },
    { level: "advanced", q: "How do you control parallelism/concurrency?", a: "Global parallelism (max task instances cluster-wide), max_active_runs per DAG, max_active_tasks (DAG concurrency), per-task pool + pool_slots, and max_active_tis_per_dag. Pools cap how many tasks hit a shared resource at once." },
    { level: "advanced", q: "List the trigger rules.", a: "all_success (default), all_failed, all_done, one_success, one_failed, one_done, none_failed, none_failed_min_one_success, none_skipped, all_skipped, always. They decide whether a task runs based on upstream states." },
    { level: "advanced", q: "What are SLAs vs timeouts?", a: "An SLA (sla=timedelta) is an expectation: if a task isn't done within it (relative to the run's logical date), an SLA-miss is recorded and callbacks/emails fire — but the task is NOT killed. Use execution_timeout to kill a task, dagrun_timeout for the DAG." },
    { level: "advanced", q: "What is Jinja templating in Airflow?", a: "Templatable fields (bash_command, sql) support Jinja with runtime context: {{ ds }} (logical date), {{ ds_nodash }}, {{ prev_ds }}, {{ macros.ds_add(ds,-1) }}, {{ var.value.x }}, {{ ti.xcom_pull(...) }}. Rendered at execution time." },
    { level: "advanced", q: "What is idempotency and why does it matter?", a: "A task run for a given logical_date yields the same result no matter how many times it runs. Achieved with INSERT OVERWRITE/partition-replace patterns. It's the precondition that makes retries and backfills safe (no duplicates)." },
    { level: "advanced", q: "Explain Dynamic DAGs.", a: "DAGs generated programmatically — a loop/config/DB query creates tasks or whole DAGs at parse time (e.g. one task per table). Airflow 2.3+ adds dynamic task mapping (.expand()) to fan out tasks at runtime from upstream output. Keep parse code cheap." },
    { level: "advanced", q: "Spark client mode vs cluster mode?", a: "In client mode the Spark driver runs where you submit (e.g. the Airflow worker) — good for interactive/small jobs and easy logs. In cluster mode the driver runs inside the cluster (YARN/K8s container) — better for production, resilient if the submitter disconnects." },
    { level: "scenario", q: "A DAG failed for 10 days; backfill without re-running every task — how?", a: "Clear only the needed task(s) for the date range (UI or airflow tasks clear -s ... -e ... -t <regex> my_dag) so only those and their downstream rerun. Or backfill with --task-regex. Idempotent tasks make this safe.", code: { lang: "bash", src: "airflow tasks clear -s 2024-01-01 -e 2024-01-10 -t transform my_dag" } },
    { level: "scenario", q: "catchup=False on the DAG but LatestOnly on some tasks — what happens?", a: "catchup=False means only the most recent interval is scheduled going forward (no historical flood). LatestOnlyOperator SKIPS its downstream on any run that isn't the latest scheduled interval — so during a backfill those latest-only branches are skipped while normal branches still process the historical date." },
    { level: "scenario", q: "How do you queue multiple DAGs with order dependencies?", a: "Use TriggerDagRunOperator so DAG A triggers DAG B on completion, or ExternalTaskSensor in B to wait for A. For many DAGs, a small controller DAG, or Airflow Datasets (data-aware scheduling) so B runs when A's dataset updates." },
    { level: "scenario", q: "How can a subset of tasks share parameters without redefining them per task?", a: "Use default_args on the DAG (applied to all tasks), params for run-time parameters, Variables for shared config, or TaskGroup(default_args=...) to scope shared args to a subgroup." },
    { level: "scenario", q: "How do you restrict the number of Variables in a DAG and why?", a: "Consolidate many keys into one JSON Variable (Variable.get('cfg', deserialize_json=True)). Each Variable.get() is a DB hit, and calling it at parse time multiplies load across every DAG scan — one JSON fetch cuts metadata-DB pressure and parse latency." }
  ],
  scenarios: [
    {
      title: "Sqoop → HDFS → Hive → Spark daily ingest",
      problem: "Each day, pull the previous day's orders from an operational MySQL DB, land it in HDFS, register a Hive partition, and run a Spark aggregation — idempotent and backfillable.",
      solution: "One @daily DAG (catchup=True to fill history): sqoop_import (BashOperator) → add_hive_partition (HiveOperator: ALTER TABLE ADD PARTITION) → spark_aggregate (SparkSubmitOperator) → quality_check (SqlSensor) → notify. Every write uses INSERT OVERWRITE ... PARTITION(dt='{{ ds }}') so retries/backfills never duplicate. Sqoop & Spark are parameterized with {{ ds }} via Jinja.",
      stack: ["Sqoop", "HDFS", "Hive", "Spark", "Airflow"]
    },
    {
      title: "Kafka → Spark → warehouse micro-batch with landing sensor",
      problem: "A streaming Kafka→S3 sink writes hourly partitions; a batch job should transform each hour only once its partition is complete, then load a warehouse table.",
      solution: "An @hourly DAG: S3KeySensor (mode=reschedule) waits for the _SUCCESS marker of s3://landing/events/{{ ds_nodash }}/{{ ts_nodash }}/ → SparkSubmitOperator transforms to Parquet → COPY/S3ToRedshiftOperator loads the warehouse → SQL quality checks. The sensor decouples the low-latency Kafka pipeline from the batch transform; deferrable sensors keep worker slots free.",
      stack: ["Kafka", "Spark", "S3", "Airflow", "Redshift"]
    },
    {
      title: "Conditional monthly rollup with branching + TaskGroups",
      problem: "A daily pipeline should additionally run an expensive monthly rollup only on the first of the month, and group the many rollup steps neatly.",
      solution: "@task.branch inspects {{ ds }}; if it's the 1st it returns monthly.rollup_start, else daily_only. The monthly steps live in a TaskGroup('monthly'). The join uses trigger_rule='none_failed_min_one_success' so the DAG completes whether or not the monthly branch ran. Spark does the heavy rollup via SparkSubmitOperator.",
      stack: ["Airflow", "Spark", "Hive"]
    },
    {
      title: "Cross-DAG fan-in with Datasets",
      problem: "Three independent source DAGs (sales, inventory, web-logs) each land a daily dataset; a fourth DAG must build a unified mart only after all three finish.",
      solution: "Use Airflow Datasets: each source DAG declares outlets=[Dataset('s3://.../sales')] etc., and the mart DAG uses schedule=[sales_ds, inv_ds, web_ds] so it runs automatically when all three update. (Alternatively three ExternalTaskSensors with aligned execution_delta.) The mart build runs a Spark/SQL job idempotently per {{ ds }}.",
      stack: ["Airflow", "Spark", "S3", "Warehouse"]
    }
  ]
});
