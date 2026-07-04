# Dagster & Prefect — Complete Study Guide

## Overview

**Dagster** and **Prefect** are the two leading *modern* Python-native data orchestrators. They emerged as answers to the pain points of **Apache Airflow** (task-centric scheduling, weak local dev, brittle testing, opaque data lineage) and each takes a distinct philosophical stance.

- **Dagster** is **asset-centric**. You declare the *data assets* your pipeline produces (a table, a file, an ML model) — not the tasks that produce them. Dagster infers the dependency graph from asset relationships, tracks materialization history, builds a lineage graph, and treats data-quality as a first-class concern. It shines when the *state of your data platform* is the thing you care about.
- **Prefect** is **flow/task-centric** but "dynamic-first." You write ordinary Python functions decorated with `@flow` and `@task`; the DAG is discovered at runtime, so branching, loops, and dynamic fan-out (`.map()`) are trivial. Prefect optimizes for *developer ergonomics* and turning existing Python into observable, retryable, scheduled workflows with minimal ceremony.

**The shift from task-centric to asset-centric.** In Airflow you answer *"what tasks should run, and in what order?"* The DAG is the unit of thought; whether the data is correct or up-to-date is invisible to the orchestrator. In an asset-centric world you answer *"what data should exist, and is it fresh/correct?"* The orchestrator knows that `orders_daily` depends on `raw_orders`, when each was last materialized, whether checks passed, and can compute exactly what to run to bring a downstream asset up to date. This inverts the mental model: **tasks are an implementation detail; assets are the contract.**

**Where they sit in a modern data platform.** Both are the **control plane** — they don't move large data through themselves. They tell Spark, dbt, Snowflake, BigQuery, Kafka consumers, and Python transforms *what* to run and *when*, track state and lineage, retry failures, and expose UIs/APIs for observability. Heavy compute is delegated (push-down) to the warehouse or cluster.

**When to use / avoid.**
- Choose **Dagster** when data lineage, data quality, freshness SLAs, partitioned backfills, and a dbt-heavy analytics stack matter — i.e. the classic "modern data stack" (dbt + Snowflake/BigQuery + BI).
- Choose **Prefect** when you have lots of existing imperative Python, need highly dynamic runtime DAGs, want the lightest-weight adoption path, or run general workflow automation (ML, scraping, ops) beyond pure analytics.
- Choose **Airflow** when you need the largest ecosystem of provider integrations, an incumbent ops team already trained on it, or scheduling of arbitrary heterogeneous jobs where data-asset semantics don't buy you much.
- **Avoid** any orchestrator as a data *processing* engine, as a low-latency request/response system, or as a streaming engine (use Kafka/Flink/Spark Structured Streaming for sub-second streams).

## Core Concepts

### Dagster building blocks

| Concept | What it is |
|---|---|
| **Software-Defined Asset (SDA)** | A declared, persistent object (`@asset`) with a name, dependencies, and a function that computes/materializes it. The core abstraction. |
| **Op** | The lowest-level unit of computation (`@op`). Assets are built on ops; you rarely write ops directly unless you need imperative graphs. |
| **Graph** | A composition of ops wired by inputs/outputs (`@graph`). |
| **Job** | An executable selection of assets or a graph, optionally with a schedule/sensor. The thing you launch. |
| **Resource** | Pluggable external dependency (a DB connection, S3 client, API client) injected into assets — swap prod vs. test implementations. |
| **IO Manager** | Handles *how* an asset's output is persisted and loaded (e.g. write DataFrame to S3 parquet, read it back for downstream). Separates business logic from storage. |
| **Partition** | A slice of an asset along a dimension (date, region). Enables incremental compute and backfills. |
| **Backfill** | Materializing many partitions of an asset (e.g. re-run 90 days). |
| **Sensor** | Event-driven trigger — polls for a condition (new file, upstream materialization, external event) and launches runs. |
| **Schedule** | Cron-based trigger for jobs. |
| **Asset Check** | A data-quality assertion attached to an asset (`@asset_check`) — not-null, row count, referential integrity. |
| **Auto-materialize / Declarative Automation** | Policies that materialize assets automatically when upstreams change or freshness is stale. |
| **Code Location** | A deployable unit of definitions (repository) loaded by the Dagster instance. |

### Prefect building blocks

| Concept | What it is |
|---|---|
| **Flow** | A `@flow`-decorated function — the container/entrypoint for a run; the observable unit. |
| **Task** | A `@task`-decorated function — a discrete, cached, retryable unit of work called from a flow. |
| **Dynamic mapping** | `my_task.map(iterable)` fans out one task over many inputs at runtime; supports `.submit()` for concurrency. |
| **Block** | A typed, reusable, UI-configurable object storing config/credentials (S3 bucket, Snowflake connector, Slack webhook). |
| **Deployment** | A server-side, schedulable, parameterizable specification of *how/where* a flow runs (schedule, work pool, params). |
| **Work Pool / Worker** | A work pool is a typed queue of scheduled runs; a worker (or the newer serverless push pools) polls it and executes runs on infra (process, Docker, Kubernetes, ECS, serverless). |
| **State** | Every task/flow has a rich state (Pending, Running, Completed, Failed, Cached, Crashed) that drives retries and observability. |
| **Artifact** | Rendered output (markdown, table, link) attached to a run for observability. |
| **Automation** | Event/trigger → action rules (notify, cancel, run deployment) in Prefect Cloud/Server. |

### The two philosophies compared

| Dimension | Airflow (task-centric) | Prefect (flow-centric, dynamic) | Dagster (asset-centric) |
|---|---|---|---|
| Unit of thought | Task in a DAG | Python function (flow/task) | Data asset |
| DAG definition | Static, parsed ahead of time | Dynamic, discovered at runtime | Static graph *inferred from assets* |
| Data lineage | External/none | External/none | **Built-in, first-class** |
| Data quality | Bolt-on | Bolt-on | **Asset checks built-in** |
| Local dev / testing | Historically painful | Just run the Python | `dagster dev`, direct function invocation |
| Dynamic fan-out | Dynamic Task Mapping (2.3+) | `.map()` (native, trivial) | Dynamic outputs / partitions |
| Best fit | Broad integrations, incumbent ops | Imperative Python, ML/ops automation | Analytics/dbt, lineage & freshness |

## Architecture

### Dagster

```
                +--------------------------------------------------+
                |                 DAGSTER WEBSERVER (UI)           |
                |  asset lineage graph, runs, checks, backfills    |
                +-------------------------+------------------------+
                                          |  GraphQL
                +-------------------------v------------------------+
                |                 DAGSTER DAEMON                   |
                |  schedules, sensors, run queue, auto-materialize |
                +-------------------------+------------------------+
                                          | submits runs
        +---------------------------------v----------------------------+
        |                       RUN LAUNCHER / EXECUTOR                |
        |     (in-process / multiprocess / K8s / Celery / Docker)      |
        +----+----------------------+---------------------------+------+
             |                      |                           |
     +-------v------+      +--------v--------+          +-------v------+
     | Code Location|      |   Resources     |          |  IO Managers |
     | (@asset defs)|      | (db, s3, dbt,   |          | (persist &   |
     |              |      |  api clients)   |          |  load assets)|
     +--------------+      +-----------------+          +--------------+
                                          |
                +-------------------------v------------------------+
                |   METADATA / EVENT STORAGE (Postgres)            |
                |   materializations, run logs, asset checks, obs. |
                +--------------------------------------------------+
```

- **Webserver (Dagit/UI):** serves the asset graph, run timeline, check results, backfill launcher. Talks GraphQL.
- **Daemon:** background process running schedules, sensors, the run-queue coordinator, and **auto-materialize/declarative automation** sensors.
- **Code locations:** your `Definitions` (assets, jobs, resources, schedules) loaded in a separate gRPC server process — user code is isolated from the system.
- **Run launcher / executor:** *where* runs start (K8sRunLauncher, DockerRunLauncher) and *how* steps within a run execute (in-process, multiprocess, k8s_job_executor).
- **Resources & IO managers:** injected config/clients and pluggable storage — the key to environment portability and testing.
- **Storage:** Postgres holds run history, event logs, materializations, and asset-check results — the source of truth for lineage & freshness.

### Prefect

```
        +-------------------------------------------------+
        |        PREFECT SERVER / PREFECT CLOUD           |
        |   API + UI: flow runs, states, logs, blocks,    |
        |   deployments, automations, work pools          |
        +-----------------+-------------------------------+
                          | schedules -> queues runs
                +---------v---------+
                |    WORK POOL      |   (typed queue of scheduled runs)
                +---------+---------+
                          | polled by
        +-----------------v------------------+
        |   WORKER  (or serverless push)     |
        | process / docker / k8s / ecs / ... |
        +-----------------+------------------+
                          | executes
                +---------v---------+
                |   FLOW RUN        |  @flow calling @task.map(), .submit()
                |   tasks + states  |  (task runner: Thread/Dask/Ray)
                +---------+---------+
                          |
                  +-------v-------+
                  |    BLOCKS     |  creds/config: S3, Snowflake, Slack...
                  +---------------+
```

- **Prefect Server/Cloud (orchestration API):** stores flow/task run states, logs, deployments, blocks, and runs automations. The engine is *hybrid* — your code and data stay in your infra; only metadata flows to the API.
- **Deployments:** the schedulable server-side spec (schedule + parameters + work pool + infra).
- **Work pools & workers:** a work pool is a typed queue; a worker polls it and spins up the run on the target infra. Newer **push/serverless work pools** submit directly to ECS/Cloud Run/etc. with no long-running worker.
- **Task runners:** control concurrency within a flow (sequential, thread-pool, Dask, Ray).
- **Blocks:** UI-managed, versioned credential/config objects referenced by name in code.

## Hands-on / Code

### Install & run locally

```bash
# Dagster
pip install dagster dagster-webserver dagster-dbt dagster-snowflake pandas
dagster dev                      # launches webserver + daemon, hot-reloads code

# Prefect
pip install -U prefect
prefect server start             # local API + UI at http://127.0.0.1:4200
```

### Dagster: software-defined assets with resources, IO manager, checks

```python
import pandas as pd
from dagster import (
    asset, asset_check, AssetCheckResult, Definitions,
    ConfigurableResource, MaterializeResult, MetadataValue,
)
from dagster_snowflake import SnowflakeResource

class ApiClient(ConfigurableResource):
    base_url: str
    def fetch_orders(self) -> pd.DataFrame:
        # ... real HTTP call ...
        return pd.DataFrame({"order_id": [1, 2, 3], "amount": [10.0, 20.0, 0.0]})

@asset(group_name="sales")
def raw_orders(api: ApiClient) -> pd.DataFrame:
    return api.fetch_orders()

@asset(group_name="sales")
def orders_clean(raw_orders: pd.DataFrame) -> MaterializeResult:
    df = raw_orders[raw_orders["amount"] > 0]
    return MaterializeResult(
        metadata={"rows": MetadataValue.int(len(df)),
                  "preview": MetadataValue.md(df.head().to_markdown())}
    )

@asset_check(asset=orders_clean)
def no_zero_amounts(orders_clean: pd.DataFrame) -> AssetCheckResult:
    bad = int((orders_clean["amount"] <= 0).sum())
    return AssetCheckResult(passed=bad == 0, metadata={"bad_rows": bad})

defs = Definitions(
    assets=[raw_orders, orders_clean],
    asset_checks=[no_zero_amounts],
    resources={"api": ApiClient(base_url="https://api.example.com"),
               "snowflake": SnowflakeResource(account="acct", user="u", password="p")},
)
```

### Dagster: partitions, schedules, sensors, backfills

```python
from dagster import (
    asset, DailyPartitionsDefinition, AssetSelection,
    define_asset_job, ScheduleDefinition, sensor, RunRequest, SensorResult,
)

daily = DailyPartitionsDefinition(start_date="2024-01-01")

@asset(partitions_def=daily)
def events_daily(context) -> None:
    day = context.partition_key                     # e.g. "2024-06-01"
    context.log.info(f"processing {day}")
    # read s3://raw/{day}/ -> write s3://curated/{day}/

# a job over the asset + a daily schedule
events_job = define_asset_job("events_job", selection=AssetSelection.assets(events_daily))
events_schedule = ScheduleDefinition(job=events_job, cron_schedule="0 3 * * *")

# a sensor that launches a run when a new S3 file lands
@sensor(job=events_job)
def new_file_sensor(context):
    new_keys = list_new_s3_keys(since=context.cursor)   # your logic
    if not new_keys:
        return SensorResult(skip_reason="no new files")
    return SensorResult(
        run_requests=[RunRequest(partition_key=k) for k in new_keys],
        cursor=new_keys[-1],
    )
```

```bash
# Backfill 90 partitions from the CLI (or one click in the UI)
dagster asset backfill --select events_daily \
  --partition-range 2024-04-01...2024-06-29
```

### Dagster: dbt integration (dbt models become Dagster assets)

```python
from pathlib import Path
from dagster import Definitions
from dagster_dbt import DbtCliResource, dbt_assets, DbtProject

dbt_project = DbtProject(project_dir=Path("analytics").resolve())
dbt_project.prepare_if_dev()

@dbt_assets(manifest=dbt_project.manifest_path)
def dbt_models(context, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()

defs = Definitions(
    assets=[dbt_models],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
)
# Each dbt model + test now appears in the Dagster asset graph with
# lineage stitched to upstream Python assets and downstream BI.
```

### Prefect: flow, tasks, retries, dynamic mapping

```python
from prefect import flow, task
import httpx

@task(retries=3, retry_delay_seconds=5, cache_key_fn=lambda *_: "orders-v1")
def fetch(page: int) -> list[dict]:
    r = httpx.get(f"https://api.example.com/orders?page={page}", timeout=30)
    r.raise_for_status()
    return r.json()["data"]

@task
def transform(record: dict) -> dict:
    return {**record, "amount": max(record["amount"], 0)}

@task
def load(records: list[dict]) -> int:
    # write to warehouse
    return len(records)

@flow(name="orders-etl", log_prints=True)
def orders_etl(pages: int = 5):
    # dynamic fan-out across pages, concurrently
    page_results = fetch.map(range(1, pages + 1))
    all_records = [rec for page in page_results.result() for rec in page]
    cleaned = transform.map(all_records)             # fan-out per record
    total = load(cleaned)
    print(f"loaded {total} rows")
    return total

if __name__ == "__main__":
    orders_etl(pages=3)
```

### Prefect: blocks, deployments, work pools

```python
from prefect_snowflake import SnowflakeConnector, SnowflakeCredentials

# 1) Save a reusable block once (or via the UI)
SnowflakeConnector(
    account="acct", user="u", database="ANALYTICS", warehouse="WH",
    schema="PUBLIC",
    credentials=SnowflakeCredentials(user="u", password="p", account="acct"),
).save("prod-snowflake", overwrite=True)

# 2) In a flow, load the block by name
from prefect import flow

@flow
def run_sql():
    conn = SnowflakeConnector.load("prod-snowflake")
    conn.execute("insert into events select * from staging")
```

```bash
# 3) Create a work pool, then deploy the flow to it on a schedule
prefect work-pool create my-pool --type process
prefect deploy ./flows/orders.py:orders_etl \
    -n orders-nightly --pool my-pool --cron "0 2 * * *"

# 4) Start a worker that executes runs from the pool
prefect worker start --pool my-pool
```

```python
# Or deploy from Python
from orders import orders_etl
orders_etl.from_source(
    source="https://github.com/acme/pipelines.git",
    entrypoint="flows/orders.py:orders_etl",
).deploy(name="orders-nightly", work_pool_name="my-pool", cron="0 2 * * *")
```

### Testing pipelines locally

```python
# Dagster: assets are just functions -> call them directly, inject fake resources
def test_orders_clean():
    raw = pd.DataFrame({"order_id": [1, 2], "amount": [5.0, -1.0]})
    result = orders_clean(raw)
    assert result.metadata["rows"].value == 1

# materialize a subset in-process for an integration test
from dagster import materialize
def test_pipeline():
    result = materialize([raw_orders, orders_clean],
                         resources={"api": FakeApiClient()})
    assert result.success

# Prefect: a flow is a callable -> run it directly in a test
def test_orders_etl():
    total = orders_etl(pages=1)      # runs synchronously, real states tracked
    assert total > 0
```

## Q&A

### Basic

**Q: What is Dagster and how does it differ from Airflow at the core?**
A: Dagster is an open-source, Python-native orchestrator built around **software-defined assets** — you declare the *data* your pipeline produces, not the tasks. It infers the dependency graph from asset relationships and tracks each asset's materialization history, lineage, freshness, and quality checks. Airflow is **task-centric**: you declare tasks and their order, and the orchestrator has no notion of the data produced. In practice this means Dagster can answer "what needs to run to make `revenue_daily` fresh?" while Airflow only knows "run these tasks in this order."

**Q: What is Prefect and what problem does it solve?**
A: Prefect is a Python-native orchestrator that turns ordinary functions into observable, retryable, schedulable workflows via `@flow` and `@task` decorators. Its DAG is **dynamic** (discovered at runtime), so branching and loops are natural. It solves the "I have working Python, I just need it scheduled, retried, monitored, and running on real infra" problem with minimal boilerplate, using a **hybrid** model where your code/data stay in your infra and only metadata goes to Prefect Cloud/Server.

**Q: What is a software-defined asset in Dagster?**
A: A software-defined asset (SDA) is a declaration — via the `@asset` decorator — of a persistent object your pipeline produces (a table, file, or model), its upstream dependencies, and the function that computes it. Dagster builds the lineage graph from these declarations and records every materialization, so the orchestrator knows the *state of your data*, not just of your tasks.

**Q: What is the difference between a flow and a task in Prefect?**
A: A **flow** is the top-level entrypoint and observable unit of a run (`@flow`); a **task** is a discrete unit of work called from within a flow (`@task`) that gets independent caching, retries, and state. Flows can call other flows (subflows). Tasks are where you put retryable/cacheable I/O; flows orchestrate them.

**Q: What are resources and IO managers in Dagster?**
A: A **resource** is a pluggable external dependency (DB connection, S3 client, API client, dbt CLI) injected into assets/ops, letting you swap prod vs. test implementations. An **IO manager** is a special resource that controls *how* an asset's output is persisted and how downstream assets load it (e.g. write a DataFrame to S3 parquet, read it back). Together they separate business logic from storage and config, which is what makes Dagster assets so testable.

**Q: What is a block in Prefect?**
A: A block is a typed, reusable, UI-configurable object that stores configuration and credentials — e.g. an `S3Bucket`, `SnowflakeConnector`, or `SlackWebhook`. You save it once (in code or the UI) and load it by name in flows, keeping secrets out of code and enabling central config management.

**Q: What is a deployment in Prefect?**
A: A deployment is a server-side, schedulable specification of *how and where* a flow runs — it binds a flow entrypoint to a schedule, parameters, and a work pool/infrastructure. Running a flow function locally executes it once; creating a deployment lets Prefect trigger it on a schedule, via API, or from the UI on your chosen infra.

### Intermediate

**Q: How do partitions and backfills work in Dagster?**
A: A `PartitionsDefinition` (daily, hourly, static, multi-dimensional) slices an asset along a dimension. Each partition materializes independently with its own history, so Dagster tracks which partitions are materialized/missing/stale. A **backfill** launches materializations across a range of partitions (e.g. 90 days) in one operation, from the UI or `dagster asset backfill`. This gives you incremental compute and clean re-processing without rewriting logic — the partition key drives what data each run reads/writes.

**Q: Explain sensors vs. schedules in Dagster.**
A: A **schedule** triggers a job on a cron cadence (`ScheduleDefinition(cron_schedule=...)`). A **sensor** is event-driven: it polls a condition (new S3 file, upstream asset materialized, external event, another run's status) and emits `RunRequest`s, using a **cursor** to remember what it has already seen so it doesn't re-fire. Use schedules for time-based cadence; sensors for "run when something happens."

**Q: What is dynamic mapping in Prefect and how does it differ from Airflow's dynamic task mapping?**
A: `my_task.map(iterable)` fans a task out over many inputs discovered *at runtime*; combined with `.submit()` and a task runner it runs them concurrently, and mapped results can feed further mapped tasks. Because Prefect's DAG is inherently dynamic, this needs no special API — it's just Python. Airflow added Dynamic Task Mapping (`.expand()`) in 2.3, but the static-DAG model constrains it (mapping over other mapped outputs and deep nesting are more limited).

**Q: What is an asset check and why does it matter?**
A: An asset check (`@asset_check`) is a data-quality assertion bound to a specific asset — not-null, row-count thresholds, uniqueness, referential integrity, freshness. It runs when the asset materializes and its pass/fail result is recorded alongside the materialization and shown in the lineage graph. This makes data quality a first-class, *observable* part of the pipeline rather than a separate testing afterthought, and can block downstream materialization on failure.

**Q: How do work pools and workers function in Prefect?**
A: A **work pool** is a typed queue that scheduled deployment runs land in. A **worker** is a long-running process that polls a specific pool and executes each run on its target infrastructure (process, Docker, Kubernetes, ECS). Newer **push/serverless work pools** skip the long-running worker and submit runs directly to serverless compute (ECS/Cloud Run/ACI). This decouples *when* to run (deployment/schedule) from *where* to run (pool/worker), so you can route different flows to different infra.

**Q: How does Dagster integrate with dbt?**
A: `dagster-dbt` parses your dbt project's `manifest.json` and turns each dbt model, seed, snapshot, and test into a Dagster asset via `@dbt_assets`. dbt models then appear in the same asset graph as your Python/Spark assets, with lineage stitched across the boundary (e.g. Python raw ingest → dbt staging/marts → BI). You run them with `dbt.cli(["build"]).stream()`, and dbt tests surface as asset checks — giving one unified lineage and quality view over the whole stack.

**Q: How do retries and caching work in Prefect?**
A: Tasks (and flows) accept `retries` and `retry_delay_seconds` (which can be a list for backoff, plus optional jitter and a `retry_condition_fn`). On failure the task re-runs up to the limit. **Caching** via `cache_key_fn` (or input-hash policies) lets a task skip re-execution and return a prior result when the key matches — useful for expensive idempotent steps and for resuming failed flow runs without redoing completed work.

**Q: What is the auto-materialize / declarative automation feature in Dagster?**
A: Instead of manually scheduling, you attach an **AutomationCondition** (formerly auto-materialize policy) to an asset — e.g. "materialize when any upstream has new data" or "when this asset is past its freshness SLA." The Dagster daemon evaluates these conditions continuously and launches exactly the runs needed to keep assets fresh. This is the asset-centric answer to scheduling: you declare the *desired state* and Dagster figures out the runs.

### Advanced

**Q: How does Dagster's execution model separate "where a run starts" from "how steps run"?**
A: Two distinct layers. The **run launcher** decides *where a whole run is launched* — `DefaultRunLauncher` (in the code server), `DockerRunLauncher` (a container per run), `K8sRunLauncher` (a K8s job per run). The **executor** decides *how steps within that run execute* — `in_process`, `multiprocess` (parallel on one host), `k8s_job_executor`/`celery_k8s_job_executor` (a pod per step). This lets you, say, launch each run as a K8s job and fan its steps out to per-step pods, tuning isolation vs. overhead independently.

**Q: How would you design idempotent, re-runnable pipelines in each tool?**
A: **Dagster:** make assets a pure function of their partition key — each run reads/writes a partition-scoped location, so re-running a partition overwrites deterministically; use IO managers so storage is uniform and testable; asset checks gate correctness. **Prefect:** make tasks idempotent (upserts / partition-scoped writes), use caching keyed on inputs so retries/resumes skip completed work, and pass a run-scoped date/idempotency key as a parameter. In both, push heavy compute to the warehouse/cluster with `MERGE`/overwrite semantics so partial failures are safe to retry.

**Q: Compare the observability models of Dagster and Prefect.**
A: **Dagster** centers observability on **assets**: the UI shows a lineage graph with each asset's last materialization, staleness, partition status, attached metadata (row counts, previews), and check results — you see the *health of your data*. **Prefect** centers on **runs and states**: a rich state machine per flow/task run (Pending→Running→Completed/Failed/Cached/Crashed), logs, artifacts (markdown/tables/links), and automations that react to state transitions — you see the *health of your executions*. Dagster answers "is my data fresh and correct?"; Prefect answers "did my runs succeed and why not?"

**Q: How does testing differ from Airflow, and why is it easier here?**
A: In both Dagster and Prefect, the unit of work is a **plain Python function**, so you unit-test by calling it directly with fabricated inputs — no scheduler, no metadata DB, no DAG parsing. Dagster additionally offers `materialize([...], resources={...})` for in-process integration tests with **fake resources injected**, and `build_asset_context()` for context-dependent assets. Prefect flows run synchronously in a test with real state tracking. Airflow historically required a running metadata DB, DAG parsing, and awkward operator instantiation to test end-to-end, which pushed teams toward brittle integration tests only.

**Q: What are the trade-offs of asset-centric vs. task-centric orchestration?**
A: **Asset-centric (Dagster)** buys lineage, freshness/SLA tracking, surgical "what's stale?" reconciliation, unified dbt integration, and data-quality as a first-class concern — at the cost of a steeper conceptual model and less natural fit for non-data, purely-imperative workflows. **Task-centric (Airflow/Prefect-tasks)** is simpler to reason about for arbitrary job orchestration and heterogeneous work, but the orchestrator is blind to data state, so lineage/freshness/quality are all bolt-ons. The rule of thumb: if the *state of your data platform* is the product, go asset-centric; if you're orchestrating arbitrary jobs, task/flow-centric is fine.

**Q: How do you manage environments (dev/staging/prod) in Dagster and Prefect?**
A: **Dagster:** swap **resources** and **IO managers** per environment via `Definitions` built from env config (e.g. a local filesystem IO manager and stub API in dev; S3 IO manager and real Snowflake in prod). Because assets depend on *interfaces*, business logic is unchanged across environments. **Prefect:** use **blocks** (env-specific credentials/config loaded by name), separate **work pools** per environment, and deployment parameters/tags; the same flow code deploys to a dev pool or prod pool with different blocks.

### Scenario-based

**Q: Your dbt + Snowflake analytics stack has no lineage and analysts can't tell if `revenue_daily` is stale. What do you propose?**
A: Adopt **Dagster** as the control plane. Wrap the dbt project with `dagster-dbt` so every model/test becomes an asset with lineage; add Python ingestion assets upstream (API/Fivetran → raw) and a `SnowflakeResource`. Attach **asset checks** (freshness, row counts, not-null on keys) and a **FreshnessPolicy/AutomationCondition** on `revenue_daily` so Dagster materializes it when upstreams change and flags it red when past SLA. Analysts get a single lineage graph showing exactly where data came from and whether it's fresh and passing checks.

**Q: A team has 40 working Python scripts (scrapers, ML jobs, ad-hoc ETL) run by cron with no visibility. Which tool and how?**
A: **Prefect**, for the lightest migration. Wrap each script's `main()` in `@flow`, decorate expensive I/O steps with `@task(retries=...)`, and move credentials into **blocks**. Create **deployments** with cron schedules pointing at **work pools** (a process pool to start, Docker/K8s pools later). Start a **worker**, and you immediately get retries, logs, states, and a UI — without re-architecting the scripts into an asset model they don't need.

**Q: You must reprocess 6 months of daily event data after fixing a transform bug. Design the backfill.**
A: In **Dagster**, define the event asset with a `DailyPartitionsDefinition`, making each run a pure function of its partition key (reads `s3://raw/{date}/`, writes `s3://curated/{date}/`). Fix the transform, then launch a **backfill** over the 180-day partition range from the UI or `dagster asset backfill --partition-range`. Dagster tracks per-partition status so you can see progress, retry only failed partitions, and downstream assets (dbt marts) automatically reflect the refreshed partitions. Push the heavy compute to Spark/Snowflake so the orchestrator only coordinates.

**Q: A flow must fan out over an unknown number of files each night and load them concurrently, with per-file retries. Which tool and how?**
A: **Prefect** fits naturally. In a `@flow`, list the files at runtime, then `process_file.map(files)` to fan out dynamically; give `process_file` `retries=3, retry_delay_seconds=[5,30,120]` for per-file resilience, and use a thread/Dask task runner plus `.submit()` for concurrency. Aggregate results with a final `load` task. Deploy it to a work pool on a nightly cron. If you also needed lineage/freshness on the loaded tables, you'd instead model them as Dagster partitioned assets with dynamic outputs.

## Real-World Scenarios

### 1) Kafka → Spark → dbt → Snowflake, orchestrated by Dagster

**Problem:** Clickstream events land in Kafka. A nightly batch must land raw events to S3, run a Spark aggregation, run dbt marts in Snowflake, validate quality, and expose lineage/freshness to analysts.

**Solution:** Model everything as Dagster assets. A `raw_events` asset (partitioned daily) drains Kafka offsets for the day to `s3://raw/{date}/` via a `KafkaResource`. A `sessionized_events` asset submits a Spark job (`SparkSubmitResource` / EMR / Databricks) reading that partition and writing curated parquet. `dagster-dbt` turns staging + mart models into downstream assets writing to Snowflake. Asset checks assert row counts and not-null keys; an `AutomationCondition`/freshness policy keeps `revenue_daily` fresh and red when stale. A schedule kicks the daily partition at 03:00; a sensor can fast-path late-arriving files. Analysts see one lineage graph: Kafka → S3 → Spark → dbt → Snowflake → BI, with check results inline.

**Stack:** Kafka, Spark, dbt, Snowflake, S3, Dagster

### 2) Migrating an Airflow-cron mess to Prefect for observability

**Problem:** A team runs 30 heterogeneous jobs (API pulls, ML retraining, report emails) via Airflow with flaky retries and no unified logs. They want observability and easy local dev without re-architecting.

**Solution:** Wrap each job's entrypoint in `@flow` and its I/O-heavy steps in `@task(retries=..., retry_delay_seconds=...)`. Move all credentials (S3, Snowflake, Slack, API keys) into **blocks**. Create per-environment **work pools** (a Docker pool in prod, a process pool in dev) and **deployments** with cron schedules. Add **automations** to Slack-notify on failure. Developers run flows directly for local testing; prod runs are scheduled onto the pools and surfaced with states, logs, and artifacts in the Prefect UI. No DAG rewrite — just decorators.

**Stack:** Prefect, Docker, Snowflake, S3, Slack

### 3) Choosing between Dagster, Prefect, and Airflow (decision worked example)

**Problem:** A platform team must standardize on one orchestrator for both an analytics stack (dbt + Snowflake + BI) and a set of ML/ops automation jobs.

**Solution:** Split by workload. For the **analytics stack**, pick **Dagster**: asset-centric lineage, dbt-native integration, partitioned backfills, freshness SLAs, and asset checks give analysts a trustworthy, observable data platform. For **ML/ops automation** with dynamic runtime fan-out and lots of existing imperative Python, **Prefect** is the lighter fit. Keep **Airflow** only if an incumbent team is deeply invested and needs its vast provider ecosystem for heterogeneous job scheduling. Document the decision matrix: *asset lineage & data quality → Dagster; dynamic Python automation → Prefect; broad legacy integrations → Airflow.* Standardizing analytics on Dagster while allowing Prefect for automation is a common, defensible split.

**Stack:** Dagster, Prefect, Airflow, dbt, Snowflake

### 4) Cross-tool trigger: Prefect flow triggers a Dagster backfill

**Problem:** An upstream ML feature pipeline runs in Prefect; when it finishes, the downstream analytics assets in Dagster must be re-materialized for the affected date.

**Solution:** At the end of the Prefect flow, emit an event or call Dagster's GraphQL API (or a webhook) to launch a partitioned run/backfill for the given date. On the Dagster side, a **sensor** watches for that external event (or a landed marker file in S3) and issues a `RunRequest(partition_key=date)`. Dagster then materializes only the affected partition and its downstream assets, recording lineage and running checks. This keeps each tool doing what it's best at — Prefect for dynamic ML orchestration, Dagster for asset lineage — while wiring them via events rather than a shared scheduler.

**Stack:** Prefect, Dagster, S3, Snowflake

## Cheat Sheet

```text
DAGSTER (asset-centric)                    PREFECT (flow/task, dynamic)
-----------------------                    ----------------------------
@asset                    declare data     @flow                entrypoint
@asset_check              data quality     @task                unit of work
@op / @graph / @job       imperative       task.map(iter)       dynamic fan-out
ConfigurableResource      inject deps      task.submit()        concurrency
IOManager                 persist/load     Block.save()/.load() creds/config
PartitionsDefinition      slices           deploy(..., cron)    schedule run
@sensor / RunRequest      event trigger    work-pool / worker   where it runs
ScheduleDefinition        cron             retries=, retry_delay retries
AutomationCondition       auto-materialize cache_key_fn         caching
dagster dev               local UI+daemon  prefect server start local API+UI
materialize([...])        in-proc test     flow()               call to test
dagster asset backfill    backfill range   .map()               runtime loop
dagster-dbt @dbt_assets   dbt -> assets    prefect-dbt          dbt tasks

WHEN TO CHOOSE
  Dagster  -> lineage, freshness SLAs, dbt/analytics, asset checks, backfills
  Prefect  -> dynamic Python, ML/ops automation, lightest adoption, .map()
  Airflow  -> biggest provider ecosystem, incumbent ops, heterogeneous jobs

GOLDEN RULES
  - Orchestrators are the control plane; push heavy compute to Spark/warehouse.
  - Dagster: assets are pure functions of a partition key -> idempotent backfills.
  - Prefect: idempotent tasks + caching -> safe retries/resumes.
  - Pass pointers (paths), not payloads, between steps.
  - Both test as plain Python functions -> unit test directly.
  - Keep secrets in resources/blocks, never in code.
```
