# Apache Airflow — Complete Study Guide

## Overview

**Apache Airflow** is an open-source platform to **programmatically author, schedule, and monitor
workflows**. Its guiding philosophy is **"workflows as code"** — every pipeline is a Python script,
so it is versionable, testable, reviewable, and dynamically generated. Airflow was created at Airbnb
(2014), donated to the Apache Software Foundation, and is now the de-facto standard workflow
orchestrator in data engineering.

A workflow in Airflow is a **DAG (Directed Acyclic Graph)** — a collection of **tasks** with
directional dependencies and no cycles. Airflow does **not** move data itself; it is an
**orchestrator**, not a data-processing engine. It tells other systems (Spark, Hive, Sqoop, dbt,
Kafka Connect, S3, warehouses) *what* to run and *when*, tracks state, retries failures, and
surfaces observability through a rich web UI.

**Where it fits in a pipeline:** Airflow sits at the *control plane*. A typical batch pipeline is:
`Sqoop/ingest → land in HDFS/S3 → Spark/Hive transform → load to warehouse → quality checks →
notify` — every arrow is an Airflow task, but the heavy lifting happens on the cluster.

**Is it an ETL tool?** Not exactly. Airflow *orchestrates* ETL but does not itself do heavy
transformation. You can do light Python transforms inside a task, but pushing gigabytes of data
*through the scheduler* is an anti-pattern — delegate to Spark/Hive/SQL.

**When to use:** scheduled batch pipelines, complex multi-step dependencies, backfills, cross-system
orchestration, ML training/retraining pipelines, cron-on-steroids.
**When *not* to use:** sub-second/real-time streaming (use Kafka Streams/Flink), event-driven
low-latency triggers (Airflow's scheduler cadence is seconds-to-minutes), or simple single-command
cron jobs where the overhead isn't worth it.

---

## Core Concepts

| Concept | What it is |
|---|---|
| **DAG** | The workflow — a Python object defining tasks + dependencies + schedule. Must be acyclic. |
| **Task** | A single unit of work (one node in the DAG). An *instance* of an Operator. |
| **Task Instance** | A specific run of a task for a specific `logical_date` (execution date). |
| **Operator** | A template/class that defines *what* a task does (BashOperator, PythonOperator, etc.). |
| **Sensor** | A special operator that *waits* for a condition (file arrives, partition ready, time passes). |
| **Hook** | A reusable interface/client to an external system (S3Hook, PostgresHook). Operators use hooks. |
| **Connection** | Stored, encrypted credentials + host/port for an external system (referenced by `conn_id`). |
| **Variable** | A key/value stored in the metadata DB for runtime config (`Variable.get(...)`). |
| **XCom** | "Cross-communication" — small messages passed *between tasks*. |
| **Executor** | The mechanism that *runs* the tasks (Sequential/Local/Celery/Kubernetes). |
| **Scheduler** | The heart of Airflow: parses DAGs, creates DAG runs, schedules task instances. |
| **Metadata DB** | Postgres/MySQL storing all DAG/task/run state, connections, variables, XComs. |
| **Trigger rule** | Condition under which a task runs given upstream states (`all_success`, `one_failed`, …). |

### Operators — the four families
- **Action operators** — *do* something: `BashOperator`, `PythonOperator`, `SparkSubmitOperator`,
  `EmailOperator`, `KubernetesPodOperator`.
- **Transfer operators** — *move* data between systems: `S3ToRedshiftOperator`,
  `MySqlToHiveOperator`, `GCSToBigQueryOperator`.
- **Sensors** — *wait* for a condition: `FileSensor`, `S3KeySensor`, `ExternalTaskSensor`,
  `HivePartitionSensor`, `SqlSensor`, `DateTimeSensor`.
- **Deferrable / async** — sensors/operators that release the worker slot while waiting
  (`mode="reschedule"` or the Triggerer + `deferrable=True`) to avoid holding worker slots.

### XComs
XComs let tasks exchange **small** pieces of data (a filename, a row count, a partition value). They
are stored in the metadata DB, so keep them tiny (default limits vary by DB — think kilobytes, not
files). In the **TaskFlow API**, returning a value from a `@task` and passing it to another `@task`
is XCom under the hood. For large data, pass a **pointer** (an S3/HDFS path), not the data itself.

### Hooks vs Connections vs Variables
- **Connection** = *where + how to authenticate* (host, login, password, extra JSON), stored
  encrypted and referenced by `conn_id`.
- **Hook** = the Python client that *uses* a Connection to talk to the system.
- **Variable** = a global config value (`env=prod`, `batch_size=1000`), not tied to a system.
Use **Connections** for credentials, **Variables** for tunables. Avoid calling `Variable.get()` at
the top level of a DAG file (it hits the DB on *every* DAG parse) — read inside tasks or use Jinja
templating.

### Task dependencies
```python
extract >> transform >> load          # extract, then transform, then load
load << transform                     # equivalent reversed form
start >> [taskA, taskB] >> end        # fan-out then fan-in

# equivalent alternatives:
task_1.set_downstream(task_2)         # explicit method form
from airflow.models.baseoperator import chain
chain(task_1, task_2, task_3)         # chain() helper for long sequences
```
`>>` (bit-shift) sets downstream; `<<` sets upstream. In TaskFlow, dependencies are inferred from
function calls: `load(transform(extract()))`.

**Three parameters to define a DAG:** at minimum a **`dag_id`** (unique identifier), a
**`start_date`** (timestamp of the first interval), and a **`schedule`** (how often it runs).

### Scheduling, cron & timetables
- `schedule="@daily"`, `"0 6 * * *"` (cron), `timedelta(hours=1)`, or a custom **Timetable** object.
- The `logical_date` (formerly `execution_date`) is the **start of the data interval**, not wall
  clock. A `@daily` run for 2024-01-01 fires *after* 2024-01-01 ends — this is intentional so the
  interval's data is complete.
- **Catchup**: if `catchup=True` (historically the default), Airflow schedules a run for every
  missed interval between `start_date` and now. Set `catchup=False` to only run the latest.
- **Backfill**: manually (re)run a DAG over a past date range via
  `airflow dags backfill -s 2024-01-01 -e 2024-01-10 my_dag`.

### Catchup vs Backfill (common confusion)
| | Catchup | Backfill |
|---|---|---|
| Trigger | Automatic by scheduler on deploy | Manual CLI command |
| Scope | From `start_date` to now | An explicit date range you pass |
| Use | Fill the gap since start | Reprocess historical/failed dates |

### Retries & SLAs
- `retries=3`, `retry_delay=timedelta(minutes=5)`, `retry_exponential_backoff=True`,
  `max_retry_delay`.
- **SLA** (`sla=timedelta(hours=2)`): if a task isn't done within the SLA *relative to the DAG run's
  logical date*, Airflow records an SLA miss and can fire `sla_miss_callback` / email. SLAs are
  *alerts*, not hard kills. Use `execution_timeout` to actually kill a long task.

### Branching
`BranchPythonOperator` (or `@task.branch`) returns the **task_id(s)** to follow; the rest are
skipped. Because downstream of a branch has skipped parents, a join task usually needs
`trigger_rule="none_failed_min_one_success"` so it still runs.

### TaskGroups
`TaskGroup` visually and logically groups related tasks in the UI (replacing the old SubDAG, which
is deprecated). Purely organizational — no separate scheduler/executor overhead like SubDAGs had.

### Idempotency
A task should produce the **same result if re-run** for the same `logical_date`. Design writes as
"delete/overwrite partition then insert" (e.g. `INSERT OVERWRITE TABLE t PARTITION(dt='{{ ds }}')`)
rather than blind appends, so retries and backfills don't duplicate data. Idempotency is what makes
backfill safe.

---

## Architecture

Airflow's core components:

1. **Webserver** — Flask/FastAPI UI: view DAGs, trigger runs, inspect logs, manage
   connections/variables.
2. **Scheduler** — continuously parses DAG files, evaluates schedules, creates **DAG runs** and
   **task instances**, and hands ready tasks to the executor. The brain of the system.
3. **Executor** — decides *how/where* tasks run (in-process, subprocess, Celery worker, K8s pod).
   The executor is a *configuration* of the scheduler process.
4. **Workers** — where task code actually executes (Celery/Kubernetes executors).
5. **Metadata Database** — Postgres/MySQL; single source of truth for all state.
6. **Triggerer** — async process powering **deferrable operators** (efficient waiting).
7. **DAG directory** — the folder of `.py` files, parsed by scheduler & workers.

```
                          ┌────────────────────────┐
     writes DAGs  ───────►│      DAG files (.py)    │
                          └────────────┬───────────┘
                                       │ parse
                                       ▼
   ┌───────────┐   reads/writes  ┌───────────┐   enqueues  ┌───────────────┐
   │ Webserver │◄───────────────►│ Scheduler │────────────►│    Executor    │
   │   (UI)    │                 │  (brain)  │             │ Seq/Local/     │
   └─────┬─────┘                 └─────┬─────┘             │ Celery/K8s     │
         │                             │                   └───────┬───────┘
         │        all state            │                           │ runs
         └──────────────┬──────────────┘                           ▼
                        ▼                                    ┌─────────────┐
                 ┌─────────────┐                             │   Workers   │
                 │ Metadata DB │◄────── state ───────────────│ (task code) │
                 │ (Postgres)  │                             └──────┬──────┘
                 └─────────────┘                                    │ calls out
                        ▲                                           ▼
                        │                              ┌──────────────────────────┐
                   ┌──────────┐                        │ Spark / Hive / Sqoop /   │
                   │Triggerer │ (async deferrable)     │ S3 / Postgres / Kafka    │
                   └──────────┘                        └──────────────────────────┘
```

### Executors compared
| Executor | Parallelism | Where tasks run | Use case |
|---|---|---|---|
| **Sequential** | 1 at a time | Scheduler process (SQLite) | Local demo/debug only. Default with SQLite. |
| **Local** | Parallel, one machine | Subprocesses on scheduler host | Small/medium single-node deployments. |
| **Celery** | Distributed | Celery workers + Redis/RabbitMQ broker | Horizontal scale-out; classic production choice. |
| **Kubernetes** | Distributed | One **pod per task** | Cloud-native; isolation, per-task resources, autoscale to zero. |
| **CeleryKubernetes** | Hybrid | Celery *and* K8s | Mix light Celery tasks with heavy isolated K8s tasks. |

**Local Executor types (via the parallelism setting):** an *unlimited* mode (spawn a subprocess per
task, bounded only by `parallelism`) and a *limited* mode (a fixed pool of worker subprocesses).

**Celery vs Kubernetes:** Celery keeps a **standing pool** of workers (fast task startup, but idle
cost and you manage a broker). Kubernetes spins up **a fresh pod per task** (perfect isolation,
per-task resource requests, scale-to-zero — at the cost of pod startup latency).

---

## Hands-on / Commands / Code

### Modern TaskFlow API (`@dag` / `@task`)
```python
from __future__ import annotations
import pendulum
from airflow.decorators import dag, task

@dag(
    dag_id="etl_taskflow",
    schedule="0 6 * * *",              # daily at 06:00
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=5)},
    tags=["etl", "demo"],
)
def etl_pipeline():

    @task
    def extract() -> dict:
        # return a small pointer / metadata via XCom (not the data itself)
        return {"source_path": "s3://raw/orders/2024-01-01/"}

    @task
    def transform(meta: dict) -> int:
        # kick off Spark here in real life; return a row count
        print(f"Transforming {meta['source_path']}")
        return 12345

    @task
    def load(row_count: int) -> None:
        print(f"Loaded {row_count} rows into the warehouse")

    load(transform(extract()))         # dependencies inferred from calls

etl_pipeline()
```

### Classic style (operators + `>>`)
```python
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
import pendulum

def _print_ctx(**context):
    print("logical_date:", context["ds"])

with DAG(
    dag_id="etl_classic",
    schedule="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    default_args={"retries": 3, "retry_delay": pendulum.duration(minutes=5)},
) as dag:

    wait = FileSensor(
        task_id="wait_for_file",
        filepath="/data/in/{{ ds }}/orders.csv",
        poke_interval=60, timeout=3600, mode="reschedule",
    )
    ingest = BashOperator(
        task_id="ingest",
        bash_command="hdfs dfs -put /data/in/{{ ds }}/orders.csv /raw/orders/{{ ds }}/",
    )
    report = PythonOperator(task_id="report", python_callable=_print_ctx)

    wait >> ingest >> report
```

### Branching
```python
from airflow.decorators import task

@task.branch
def choose(**context):
    if context["ds"].endswith("01"):     # first of the month
        return "monthly_rollup"
    return "daily_only"
```

### Orchestrating Spark
```python
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

spark_job = SparkSubmitOperator(
    task_id="spark_transform",
    application="/opt/jobs/transform.py",
    conn_id="spark_default",
    conf={"spark.executor.instances": "10"},
    application_args=["--date", "{{ ds }}"],
)
```

### Useful CLI commands
```bash
airflow db init                       # initialize the metadata DB
airflow dags list                     # list all DAGs
airflow dags trigger my_dag           # manually trigger a run
airflow dags backfill -s 2024-01-01 -e 2024-01-10 my_dag
airflow tasks test my_dag my_task 2024-01-01   # run one task, no scheduler/DB state
airflow dags test my_dag 2024-01-01            # run whole DAG locally
airflow tasks list my_dag --tree      # show task tree
airflow connections add my_pg --conn-uri 'postgres://user:pw@host:5432/db'
airflow variables set env prod
airflow dags pause my_dag / airflow dags unpause my_dag
airflow scheduler   /   airflow webserver
```

---

## Q&A

### Basic

**Q: What is Apache Airflow?**
A: An open-source platform to author, schedule, and monitor workflows *as code*. Workflows are
Python-defined DAGs of tasks; Airflow schedules them, tracks state, retries failures, and provides a
web UI. It is an **orchestrator**, not a data engine.

**Q: Is Airflow an ETL tool?**
A: Not strictly. It *orchestrates* ETL/ELT by triggering other tools, but it isn't designed to
process large volumes of data itself. Heavy transformation belongs in Spark/Hive/SQL; Airflow
coordinates the steps.

**Q: What is a DAG?**
A: A **Directed Acyclic Graph** — the workflow definition. Nodes are tasks, edges are dependencies,
and there are no cycles (so execution always terminates).

**Q: What is a Task vs an Operator?**
A: An **Operator** is a reusable template describing *what* to do (e.g., `BashOperator`). A **Task**
is a specific parameterized instance of an operator placed in a DAG. A **Task Instance** is one run
of that task for a given logical date.

**Q: Name the operator families.**
A: **Action** (do work — Bash/Python/SparkSubmit), **Transfer** (move data between systems), and
**Sensors** (wait for a condition). Deferrable operators are an async variant.

**Q: What are the components of Airflow's architecture?**
A: Webserver (UI), Scheduler (brain), Executor + Workers (run tasks), Metadata DB (state), Triggerer
(async deferrables), and the DAG files directory.

**Q: What is the metadata database?**
A: A relational DB (Postgres/MySQL in production; SQLite for local) that stores all DAG/run/task
state, connections, variables, and XComs. It is the single source of truth.

**Q: How do you test a DAG after writing it?**
A: Run it end-to-end locally — `airflow dags test my_dag 2024-01-01` (whole DAG, no scheduler state)
or `airflow tasks test my_dag my_task 2024-01-01` (single task). Then trigger it in a local UI and
watch the grid view. Beyond execution, write **unit tests** against DAG config and callables
(pytest). An untested DAG isn't production-ready.

**Q: Given a `data_interval_start` and `data_interval_end`, when does a DAG run?**
A: The DAG runs at (after) the **`data_interval_end`**, not the start — so the interval's data is
complete before processing. For a `@daily` run covering 2024-03-17, the interval is
`[2024-03-17 00:00, 2024-03-18 00:00)` and it executes at `2024-03-18 00:00`. During backfill, if
current time is past `data_interval_end`, it's queued immediately.

**Q: How do you set task dependencies?**
A: With bit-shift operators: `a >> b` (a then b), `b << a` (equivalent), and lists for fan-out/in:
`start >> [a, b] >> end`. In TaskFlow, dependencies come from function-call wiring.

### Intermediate

**Q: What are the Executors and how do they differ?**
A: **Sequential** (one task, SQLite, debug only), **Local** (parallel on one host), **Celery**
(distributed workers via a Redis/RabbitMQ broker), **Kubernetes** (one pod per task). Celery keeps a
standing worker pool; Kubernetes creates ephemeral per-task pods with isolation and autoscaling.

**Q: What are Local Executors and their types?**
A: The LocalExecutor runs tasks as parallel subprocesses on the scheduler machine. It has an
*unlimited* mode (one subprocess per queued task, bounded by `parallelism`) and a *limited* mode (a
fixed-size pool of persistent worker subprocesses).

**Q: What is a Celery Executor?**
A: A distributed executor where the scheduler enqueues tasks onto a message **broker** (Redis or
RabbitMQ) and a pool of **Celery workers** pulls and runs them. It scales horizontally by adding
workers, with a result backend to report status.

**Q: How is the Kubernetes Executor different from Celery?**
A: Kubernetes launches a **new pod for every task** (perfect isolation, per-task CPU/memory, scale to
zero, no broker) whereas Celery uses a **long-running worker pool** (lower per-task startup latency
but idle cost and broker maintenance).

**Q: What are XComs and their purpose?**
A: "Cross-communication" — a mechanism to pass **small** values between tasks via the metadata DB
(`xcom_push` / `xcom_pull`; return values in TaskFlow). Keep them tiny; pass pointers (paths), not
big data.

**Q: What are Variables (the Variable class)?**
A: Global key/value config stored in the metadata DB, read with `Variable.get("key")` (JSON supported
with `deserialize_json=True`). Good for tunables/environment flags. Avoid reading them at DAG top
level (parsed on every scan) — read inside tasks or via Jinja.

**Q: How does Airflow talk to third-party systems (S3, Postgres, MySQL)?**
A: Via **Hooks** that use **Connections**. A Connection stores encrypted host/login/password/extra
(referenced by `conn_id`); a Hook (`S3Hook`, `PostgresHook`) is the client that uses it. Operators
call hooks internally.

**Q: What states can a Task Instance be in?**
A: `none` → `scheduled` → `queued` → `running` → then `success` / `failed`, plus `up_for_retry`,
`up_for_reschedule`, `upstream_failed`, `skipped`, `removed`, `deferred`. The ideal flow is
`scheduled → queued → running → success`.

**Q: What is the TaskFlow API and why is it helpful?**
A: A decorator-based style (`@dag`, `@task`) introduced in Airflow 2.0. You write plain Python
functions; passing return values automatically wires XComs and dependencies. It removes boilerplate
and makes DAGs read like normal code.

**Q: What are the limitations of the TaskFlow API?**
A: It's ideal for Python callables; mixing with classic operators/cross-DAG deps can be awkward.
XCom-passed objects must be serializable and small, and very complex control flow can still be
clearer with explicit operators. It doesn't replace operators for external systems.

**Q: What is branching, and what's the join gotcha?**
A: `BranchPythonOperator` / `@task.branch` returns the task_id(s) to execute; others are **skipped**.
A downstream join then has skipped parents, so it needs
`trigger_rule="none_failed_min_one_success"` to still run.

**Q: What are TaskGroups?**
A: A UI/logical grouping of related tasks (the modern replacement for deprecated SubDAGs). They
declutter large DAGs without the scheduling overhead SubDAGs incurred.

**Q: What are Sensors, and what's `mode="reschedule"`?**
A: Operators that **wait** for a condition (file, partition, time, external task). In `poke` mode
they hold a worker slot while polling; in `reschedule` mode they release the slot between pokes
(better for long waits). Deferrable sensors use the Triggerer for fully async waiting.

**Q: Explain the ExternalTaskSensor.**
A: A sensor that waits for a **task (or DAG) in another DAG** to reach a state (default `success`)
for a matching execution date, enabling cross-DAG dependencies. Align `execution_delta` /
`execution_date_fn` so the dates line up.

**Q: How are Connections used?**
A: They centralize credentials for external systems, added via UI/CLI/env var
(`AIRFLOW_CONN_MY_DB=...`) or a secrets backend (Vault, AWS Secrets Manager). Operators/hooks
reference them by `conn_id`, keeping secrets out of DAG code.

### Advanced

**Q: What is catchup, and how does it relate to backfill?**
A: **Catchup** (DAG-level) makes the scheduler automatically create a run for *every* missed interval
from `start_date` to now when the DAG is enabled. **Backfill** is a *manual* CLI run over an explicit
date range. Both rely on idempotent tasks to be safe. Set `catchup=False` to avoid a flood on deploy.

**Q: How do you control parallelism/concurrency?**
A: Multiple knobs: global `parallelism` (max task instances cluster-wide), `max_active_runs` per DAG,
`max_active_tasks` (DAG concurrency), per-task `pool` + `pool_slots`, and `task_concurrency` /
`max_active_tis_per_dag`. **Pools** cap how many tasks hit a shared resource (e.g., a DB) at once.

**Q: List the trigger rules.**
A: `all_success` (default), `all_failed`, `all_done`, `one_success`, `one_failed`, `one_done`,
`none_failed`, `none_failed_min_one_success`, `none_skipped`, `all_skipped`, and `always`. They
decide whether a task runs based on upstream states.

**Q: What are SLAs, and how do they differ from timeouts?**
A: An **SLA** (`sla=timedelta(...)`) is an *expectation*: if a task isn't complete within the SLA
relative to the run's logical date, an SLA-miss is recorded and callbacks/emails fire — but the task
is **not** killed. To *kill* a task use `execution_timeout`; for the whole DAG use `dagrun_timeout`.

**Q: How do you triage and handle DAG failures?**
A: A failure shows as a red square in the **grid view**; open the task's **logs** to find the
exception. Fix the code/config and re-run by **clearing** the task state. If a task fails
intermittently but succeeds on retry (e.g. a late SFTP file), use `retries` + `retry_delay`. For
proactive alerting, wire `on_failure_callback` / `on_success_callback` (or `sla_miss_callback`) to
notify PagerDuty/Slack or record to a DB.

**Q: How do you deploy Airflow to production?**
A: Options: a managed cloud service (AWS MWAA, GCP Composer, Azure), self-managed on **Kubernetes**
(full control, more ops burden), or **Astronomer/Astro** (the leading managed Airflow PaaS with CLI,
resource allocation, RBAC, and in-place upgrades). Local/dev is fine on Docker Compose or the Astro
CLI.

**Q: What is Jinja templating in Airflow?**
A: Templatable fields (like `bash_command`, `sql`) support Jinja `{{ }}` with runtime context —
`{{ ds }}` (logical date), `{{ ds_nodash }}`, `{{ prev_ds }}`, `{{ macros.ds_add(ds, -1) }}`,
`{{ var.value.my_var }}`, `{{ ti.xcom_pull(...) }}`. Rendered at execution time so each run gets the
right date/values.

**Q: What are Macros?**
A: Predefined variables/functions exposed inside Jinja templates — `macros.ds_add`,
`macros.datetime`, `macros.timedelta`, `macros.uuid`, etc. — for date math and helpers without
writing Python in the DAG body.

**Q: What is idempotency and why does it matter?**
A: A task run for a given logical date yields the same result no matter how many times it runs.
Achieved with `INSERT OVERWRITE`/partition-replace patterns and deterministic outputs. It's the
precondition that makes retries and backfills safe (no duplicates).

**Q: Explain Dynamic DAGs.**
A: DAGs generated programmatically — a loop/config/DB query creates tasks or entire DAGs at parse
time (e.g., one task per table in a list). Airflow 2.3+ adds **dynamic task mapping**
(`.expand()`) to fan out tasks at *runtime* based on upstream output. Keep top-level parse code
cheap.

**Q: What is Data Lineage?**
A: The record of where data comes from, how it's transformed, and where it goes. Airflow surfaces
lineage via `inlets`/`outlets` and OpenLineage integration, aiding debugging, impact analysis, and
compliance.

**Q: What is the SparkSubmitOperator / SparkJDBCOperator / SparkSqlOperator?**
A: `SparkSubmitOperator` runs `spark-submit` for a Spark app (jar/py) via a Spark connection.
`SparkJDBCOperator` moves data between Spark and a JDBC source. `SparkSqlOperator` runs Spark SQL
statements. All let Airflow orchestrate Spark without embedding cluster logic in the DAG.

**Q: Client mode vs Cluster mode for Spark jobs?**
A: In **client** mode the Spark **driver runs where you submit** (e.g., the Airflow worker) — good
for interactive/small jobs and easy log access. In **cluster** mode the **driver runs inside the
cluster** (a YARN/K8s container) — better for production long-running jobs and resilience, since the
submitting host can disconnect.

**Q: How does the Executor fit into the task lifecycle?**
A: The scheduler marks a task `scheduled` → `queued` and hands it to the executor; the executor
places it on a worker (subprocess/Celery task/K8s pod), where it runs and reports `success`/`failed`
back to the metadata DB, which the scheduler and UI observe.

### Scenario-based

**Q: A DAG failed for the last 10 days and you must backfill, but *not* re-run every task — how?**
A: Clear only the needed task(s) for the date range in the UI (or
`airflow tasks clear -s ... -e ... -t <task_regex> my_dag`) so only those and their downstream rerun.
Alternatively run `airflow dags backfill` with `--task-regex` to target a subset. Idempotent tasks
make this safe.

**Q: You set `catchup=False` on the DAG but `latest_only` on some tasks — what happens?**
A: `catchup=False` means only the most recent interval is scheduled going forward (no historical
flood). `LatestOnlyOperator` **skips its downstream** on any run that is *not* the latest scheduled
interval — so during a manual backfill those latest-only branches are skipped, while the normal
branches still process the historical date. It's a way to keep "notify/refresh" steps from firing on
old backfilled dates.

**Q: How would you queue multiple DAGs with order dependencies?**
A: Use `TriggerDagRunOperator` to have DAG A trigger DAG B on completion, or `ExternalTaskSensor` in
B to wait for A. For many DAGs, a small "controller" DAG orchestrating triggers, or Airflow
**Datasets** (data-aware scheduling) so B runs when A's dataset updates.

**Q: How do you handle a task with no dependencies on any other task?**
A: Just leave it unconnected — it runs in parallel at the start of the DAG run, subject to
executor/pool limits. If it should still gate the DAG's completion, wire it into a final join task.

**Q: How can a subset of tasks share parameters without redefining them per task?**
A: Use `default_args` on the DAG (applied to all tasks), `params` for run-time parameters,
`Variable`s for shared config, or `TaskGroup(default_args=...)` to scope shared args to a subgroup.

**Q: How do you restrict the number of Variables used in a DAG, and why?**
A: Consolidate many keys into **one JSON Variable** (`Variable.get("cfg", deserialize_json=True)`).
Why: each `Variable.get()` is a DB hit, and calling it at parse time multiplies load across every DAG
scan — one JSON fetch reduces metadata-DB pressure and parse latency.

---

## Real-World Scenarios

### 1) Sqoop → HDFS → Hive daily ingest (orchestrated by Airflow)
**Problem:** Every day, pull the previous day's `orders` from an operational MySQL DB, land it in
HDFS, register it as a Hive partition, and run a Spark aggregation — all idempotent and backfillable.
**Solution:** One `@daily` DAG (`catchup=True` so historical dates can fill):
`sqoop_import (BashOperator)` → `add_hive_partition (HiveOperator: MSCK REPAIR / ALTER TABLE ADD
PARTITION)` → `spark_aggregate (SparkSubmitOperator)` → `quality_check (SqlSensor / PythonOperator)`
→ `notify`. Every write uses `INSERT OVERWRITE ... PARTITION(dt='{{ ds }}')` so retries and backfills
never duplicate. Sqoop and Spark are parameterized with `{{ ds }}` via Jinja.
**Stack:** Sqoop, HDFS, Hive, Spark, Airflow.

### 2) Kafka → Spark → warehouse micro-batch with a landing sensor
**Problem:** A streaming Kafka→S3 sink writes hourly partitions; a batch job should transform each
hour *only once the partition is complete*, then load a warehouse table.
**Solution:** A `@hourly` DAG: `S3KeySensor` (mode `reschedule`) waits for the `_SUCCESS` marker of
`s3://landing/events/{{ ds_nodash }}/{{ ts_nodash }}/` → `SparkSubmitOperator` transforms to Parquet
→ `S3ToRedshiftOperator`/`COPY` loads the warehouse → `dbt`/SQL quality checks. The sensor decouples
the low-latency Kafka pipeline from the batch transform; deferrable sensors keep worker slots free.
**Stack:** Kafka, Spark, S3, Airflow, Redshift.

### 3) Conditional monthly rollup with branching + TaskGroups
**Problem:** A daily pipeline should additionally run an expensive monthly rollup only on the first
of the month, and group the many rollup steps neatly.
**Solution:** `@task.branch` inspects `{{ ds }}`; if it's the 1st it returns `monthly.rollup_start`,
else `daily_only`. The monthly steps live in a `TaskGroup("monthly")`. The join uses
`trigger_rule="none_failed_min_one_success"` so the DAG completes whether or not the monthly branch
ran. Spark does the heavy rollup via `SparkSubmitOperator`.
**Stack:** Airflow, Spark, Hive.

### 4) Cross-DAG dependency for a fan-in warehouse load
**Problem:** Three independent source DAGs (sales, inventory, web-logs) each land a daily dataset; a
fourth DAG must build a unified mart only after *all three* finish.
**Solution:** Use Airflow **Datasets**: each source DAG declares `outlets=[Dataset("s3://.../sales")]`
etc., and the mart DAG is `schedule=[sales_ds, inv_ds, web_ds]` so it runs automatically when all
three update. (Alternatively, three `ExternalTaskSensor`s in the mart DAG with aligned
`execution_delta`.) The mart build runs a Spark/SQL job idempotently per `{{ ds }}`.
**Stack:** Airflow (Datasets), Spark, S3, warehouse.

---

## Cheat Sheet

- **Airflow = orchestrator**, not a data engine. Workflows-as-code (Python).
- **DAG** = acyclic graph of **tasks**; **Operator** = task template; **Task Instance** = one run.
- **Operator families:** Action, Transfer, Sensor (+ deferrable).
- **Dependencies:** `a >> b`, `b << a`, `start >> [a,b] >> end`; TaskFlow infers from calls.
- **Executors:** Sequential (debug) · Local (1 host) · Celery (broker + workers) · Kubernetes (pod/task).
- **XCom** = small inter-task messages via metadata DB — pass pointers, not payloads.
- **Hook** uses **Connection** (creds by `conn_id`); **Variable** = global config (prefer one JSON).
- **Schedule:** `@daily`, cron `0 6 * * *`, `timedelta`, or custom Timetable. `logical_date` = interval start.
- **Catchup** (auto, from start_date) vs **Backfill** (manual date range). Both need **idempotency**.
- **Retries:** `retries`, `retry_delay`, `retry_exponential_backoff`. **SLA** = alert; **execution_timeout** = kill.
- **Branch:** `@task.branch` returns task_id(s); join needs `none_failed_min_one_success`.
- **TaskGroup** replaces deprecated SubDAG (organization only).
- **Sensors:** `mode="reschedule"` or deferrable to free worker slots; `ExternalTaskSensor` = cross-DAG.
- **Concurrency:** `parallelism`, `max_active_runs`, `max_active_tasks`, **pools**.
- **Trigger rules:** `all_success` (default), `all_done`, `one_failed`, `none_failed_min_one_success`, `always`, …
- **Jinja:** `{{ ds }}`, `{{ ds_nodash }}`, `{{ ti.xcom_pull(...) }}`, `{{ var.value.x }}`, `macros.ds_add`.
- **Key CLI:** `dags trigger|backfill|test|pause`, `tasks test|clear|list`, `connections add`, `variables set`.
- **Spark ops:** `SparkSubmitOperator`, `SparkJDBCOperator`, `SparkSqlOperator`; **cluster mode** for prod.
- **Data-aware scheduling:** **Datasets** (`outlets`/`schedule=[ds]`) for cross-DAG fan-in.
