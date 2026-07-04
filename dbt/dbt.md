# dbt (data build tool) — Complete Study Guide

## Overview

**dbt (data build tool)** is the **transformation layer** of the modern data stack. It lets you build data pipelines using **plain SQL `SELECT` statements** that dbt compiles, orders, and runs against your cloud data warehouse. dbt does **not** extract or load data and it does **not** have its own compute engine — it pushes all transformation work *down into* the warehouse (Snowflake, BigQuery, Databricks, Redshift, Postgres). It is the **"T" in ELT**.

**The problem it solves.** Before dbt, SQL transformations lived as a tangle of stored procedures, scheduled scripts, and hand-maintained `CREATE TABLE AS` jobs with no version control, no tests, no dependency tracking, and no documentation. dbt brings **software-engineering discipline to analytics**: version control (git), modularity (`ref()`), testing, documentation, CI/CD, and a dependency **DAG** that dbt builds automatically from your code.

**Where it sits in a modern platform.**
```
Sources → [Fivetran/Airbyte/Kafka]  →  Warehouse (raw)  →  dbt (transform)  →  Marts  →  [BI / ML / Reverse-ETL]
           EXTRACT + LOAD              Snowflake/BQ/       models,tests,        analytics-ready
                                       Databricks          docs, DAG            tables & views
```
dbt is typically **triggered by an orchestrator** (Airflow, Dagster, dbt Cloud scheduler) *after* raw data lands in the warehouse.

**The analytics-engineering role.** dbt created and popularized the **analytics engineer** — someone who sits between the data engineer (pipelines, ingestion, infra) and the data analyst (dashboards, insight). The analytics engineer owns the transformation layer: clean, tested, documented, reusable data models. dbt is their primary tool.

**When to use dbt**
- You have a cloud MPP warehouse/lakehouse and want SQL transformations.
- You want tests, docs, lineage, and CI on your data models.
- Multiple people collaborate on shared business logic (DRY metrics).

**When to avoid / it's a poor fit**
- **Streaming / sub-second latency** — dbt is batch/micro-batch, not a streaming engine (use Flink/Kafka Streams/Spark Structured Streaming).
- **Extraction & loading** — that's Fivetran/Airbyte/custom ingestion, not dbt.
- **Row-by-row imperative logic**, ML training, or heavy Python-only work (though dbt now supports Python models on Snowpark/BigQuery/Databricks for specific cases).
- Tiny datasets where a warehouse is overkill.

---

## Core Concepts

### ELT vs ETL

| | **ETL** (classic) | **ELT** (dbt era) |
|---|---|---|
| Order | Extract → **Transform** → Load | Extract → Load → **Transform** |
| Transform runs | On a separate engine (Informatica, Spark cluster) *before* loading | **Inside the warehouse** on raw data already loaded |
| Compute | Dedicated ETL infra | Elastic warehouse compute (pay-per-query) |
| Raw data | Often discarded | **Kept** in warehouse — re-transform anytime |
| Skillset | ETL specialists | Analytics engineers writing SQL |
| Why the shift | Cloud warehouses made storage cheap and compute elastic, so "load raw, transform later in SQL" won |

dbt is the canonical ELT transformer: raw data is already loaded; dbt transforms it *in place*.

### Models

A **model** is a single `.sql` file containing **one `SELECT` statement**. Its filename is the name of the resulting table/view. dbt wraps your `SELECT` in the appropriate DDL (`CREATE VIEW AS` / `CREATE TABLE AS`) based on its **materialization**. You never write `CREATE`, `DROP`, or `INSERT` — dbt handles the boilerplate and dependency ordering.

### `ref()` and `source()` — the DAG

The two most important Jinja functions:

- **`{{ ref('model_name') }}`** — reference another dbt model. dbt substitutes the correct fully-qualified relation name *and* records a dependency edge.
- **`{{ source('schema', 'table') }}`** — reference **raw, ingested** data defined in YAML. Marks the entry points of the graph.

Because every model declares its inputs via `ref()`/`source()`, dbt **infers the entire dependency DAG automatically** — no hand-maintained ordering. `dbt run` topologically sorts and executes models in the right order, parallelizing independent branches.

### Materializations

| Materialization | What dbt builds | Rebuild cost | Freshness | Use when |
|---|---|---|---|---|
| **view** | `CREATE VIEW` | cheap (no storage) | always live | light transforms, staging |
| **table** | `CREATE TABLE AS` (full rebuild) | full recompute each run | as of last run | heavy joins queried often |
| **incremental** | table built once, then **only new/changed rows** appended/merged | processes only the delta | as of last run | large event/fact tables |
| **ephemeral** | **not** built in DB — inlined as a CTE into referencing models | none | n/a | small reusable logic, avoid clutter |

**Incremental strategies** (how new rows are written): `append` (just insert), `merge` (upsert on a `unique_key` — default on Snowflake/BigQuery/Databricks), `delete+insert` (delete matching keys then insert — Redshift/Postgres), `insert_overwrite` (replace whole partitions — great on BigQuery/Spark for partitioned tables). `microbatch` (dbt 1.9+) splits incremental loads into time-based batches for reliable backfills.

### Tests

- **Generic (schema) tests** — reusable assertions declared in YAML: `unique`, `not_null`, `accepted_values`, `relationships` (referential integrity). Ship with dbt; `dbt-utils` adds many more.
- **Singular tests** — a hand-written `.sql` file in `tests/` that returns **rows that violate** a rule; zero rows = pass.
- **Unit tests** (dbt 1.8+) — test model **logic** against small **mocked inputs** with expected outputs, so you validate SQL correctness in CI without touching production data.

### Snapshots (SCD Type 2)

**Snapshots** capture how a mutable source row changes over time, implementing **Slowly Changing Dimension Type 2** — adding `dbt_valid_from` / `dbt_valid_to` columns so you can query historical state. Strategies: `timestamp` (trust an `updated_at` column) or `check` (compare a list of columns).

### Seeds

**Seeds** are small **CSV files** in `seeds/` that dbt loads into the warehouse with `dbt seed`. For static reference/lookup data (country codes, mappings, category labels) — version-controlled alongside your models. Not for large or frequently-changing data.

### Jinja & Macros

dbt SQL is templated with **Jinja**. **Macros** are reusable functions (`{% macro %}`) — the DRY mechanism for SQL. dbt ships built-ins (`ref`, `source`, `config`, `var`, `is_incremental`, `run_query`, `dbt_utils.*`). You write your own for repeated logic (e.g., a `cents_to_dollars` macro).

### Packages

**Packages** are shareable bundles of models/macros installed via `packages.yml` + `dbt deps`. The essential one is **`dbt-utils`** (surrogate keys, date spine, cross-db functions, extra tests). Others: `dbt_expectations` (Great-Expectations-style tests), `codegen`, `audit_helper`, `dbt_project_evaluator`.

### Sources & Freshness

Declaring raw tables as **sources** enables: documentation, lineage from the true origin, and **source freshness** checks (`dbt source freshness`) that `warn`/`error` if data is stale based on a `loaded_at_field`.

### Documentation, Exposures & Lineage

`dbt docs generate` + `dbt docs serve` build a searchable site with descriptions and an interactive **lineage graph (DAG)** spanning sources → models → **exposures**. An **exposure** represents a downstream consumer (a dashboard, ML model, app) so lineage extends into the BI layer.

### dbt Core vs dbt Cloud

| | **dbt Core** | **dbt Cloud** |
|---|---|---|
| What | Free, open-source CLI (`pip install dbt-core`) | Managed SaaS on top of Core |
| Cost | Free | Paid (seat-based) |
| Runs | You self-host / orchestrate (Airflow, cron, K8s) | Built-in **scheduler**, IDE, CI, API |
| Extras | — | Web IDE, job scheduling, hosted docs, **Semantic Layer**, RBAC, environments |
| Best for | Teams with their own orchestration | Teams wanting turnkey scheduling & governance |

### Semantic Layer / MetricFlow

The **dbt Semantic Layer** (powered by **MetricFlow**) lets you define **metrics once** (e.g. `revenue`, `active_users`) on top of **semantic models** and query them consistently from BI tools/APIs. It generates correct SQL on the fly, guaranteeing every tool computes a metric the *same* way — killing the "which dashboard is right?" problem.

### Project Structure (staging / intermediate / marts)

The dbt-Labs-recommended layering:
- **staging (`stg_`)** — 1:1 with source tables; light cleanup only (rename, cast, basic typing). Views.
- **intermediate (`int_`)** — reusable building blocks: joins, business logic, fan-out. Ephemeral/views.
- **marts (`fct_` / `dim_`)** — business-conception, analytics-ready tables consumed by BI. Tables/incremental.

---

## Architecture

**dbt is a compiler + runner**, not a database. It reads your project, resolves `ref()`/`source()` into a DAG, compiles Jinja+SQL into raw SQL, and dispatches that SQL to the warehouse over a connection defined in `profiles.yml` (via an **adapter**).

```
        YOUR dbt PROJECT (git)
   ┌────────────────────────────────────┐
   │  models/*.sql   (SELECTs + Jinja)  │
   │  models/*.yml   (tests, docs, src) │
   │  macros/  seeds/  snapshots/ tests/│
   │  dbt_project.yml   packages.yml    │
   └───────────────┬────────────────────┘
                   │  dbt run / test / build
                   ▼
        ┌─────────────────────┐        profiles.yml
        │   dbt CORE ENGINE   │  ┌── connection + creds
        │  • parse project    │  │
        │  • build DAG (ref)  │  │   ADAPTER
        │  • render Jinja→SQL │◄─┘  (dbt-snowflake,
        │  • order & run      │      dbt-bigquery,
        └──────────┬──────────┘      dbt-databricks…)
                   │  compiled SQL (CREATE/MERGE…)
                   ▼
        ┌─────────────────────────────────────┐
        │        DATA WAREHOUSE / LAKEHOUSE    │
        │  Snowflake · BigQuery · Databricks · │
        │  Redshift · Postgres · Spark         │
        │  (all compute happens HERE)          │
        └─────────────────────────────────────┘
```

**Key artifacts** dbt produces in `target/`: `manifest.json` (the whole project graph — nodes, deps, configs; the basis for lineage & metadata tools), `run_results.json` (outcomes/timings), and compiled SQL. `manifest.json` is what tools like the Semantic Layer, `dbt-artifacts`, and observability platforms consume.

**dbt on each platform** — same SQL-first workflow, different **adapter**:
- **Snowflake** (`dbt-snowflake`) — warehouses, roles, `merge` incrementals, cloning, dynamic tables.
- **BigQuery** (`dbt-bigquery`) — partitioning/clustering configs, `insert_overwrite` on partitions, slots.
- **Databricks / Spark** (`dbt-databricks`, `dbt-spark`) — Delta Lake, `merge`/`insert_overwrite`, Unity Catalog, liquid clustering; Python models via PySpark.
- **Redshift / Postgres** — `delete+insert` incremental (no native merge historically).

---

## Hands-on / Code

**Install & scaffold**
```bash
pip install dbt-snowflake          # core + the Snowflake adapter
dbt init analytics                 # scaffold a project (creates dbt_project.yml, folders)
cd analytics
dbt debug                          # verify warehouse connection (profiles.yml)
dbt deps                           # install packages from packages.yml
```

**Everyday commands**
```bash
dbt run                            # build all models
dbt run --select stg_orders+       # a model and everything downstream (+)
dbt run --select +fct_orders       # a model and everything upstream
dbt test                           # run all tests
dbt build                          # run + test + seed + snapshot, in DAG order (the pro move)
dbt seed                           # load CSV seeds
dbt snapshot                       # capture SCD2 history
dbt source freshness               # check raw-source staleness
dbt docs generate && dbt docs serve   # build + browse docs/lineage
dbt run --select state:modified+ --defer --state ./prod   # Slim CI: only changed models
```

**A staging model** — `models/staging/stg_orders.sql`
```sql
with source as (
    select * from {{ source('jaffle_shop', 'raw_orders') }}
),
renamed as (
    select
        id            as order_id,
        user_id       as customer_id,
        order_date,
        status,
        cast(amount as numeric(18,2)) as amount
    from source
)
select * from renamed
```

**A mart with `ref()`** — `models/marts/fct_orders.sql`
```sql
select
    o.order_id,
    o.customer_id,
    o.order_date,
    o.amount,
    c.customer_name
from {{ ref('stg_orders') }} o
left join {{ ref('stg_customers') }} c
    on o.customer_id = c.customer_id
```

**An incremental model with `is_incremental()`**
```sql
{{ config(
    materialized='incremental',
    unique_key='event_id',
    incremental_strategy='merge',
    on_schema_change='append_new_columns'
) }}

select
    event_id,
    user_id,
    event_type,
    event_ts
from {{ source('app', 'events') }}

{% if is_incremental() %}
  -- only scan rows newer than what we already loaded
  where event_ts > (select coalesce(max(event_ts), '1900-01-01') from {{ this }})
{% endif %}
```

**Schema YAML — tests, docs, sources** — `models/staging/_stg_orders.yml`
```yaml
version: 2

sources:
  - name: jaffle_shop
    database: raw
    schema: public
    freshness:
      warn_after:  {count: 12, period: hour}
      error_after: {count: 24, period: hour}
    loaded_at_field: _loaded_at
    tables:
      - name: raw_orders
      - name: raw_customers

models:
  - name: stg_orders
    description: "Cleaned one-row-per-order staging model."
    columns:
      - name: order_id
        description: "Primary key."
        tests: [unique, not_null]
      - name: customer_id
        tests:
          - relationships:
              to: ref('stg_customers')
              field: customer_id
      - name: status
        tests:
          - accepted_values:
              values: ['placed','shipped','completed','returned']
```

**A singular test** — `tests/assert_amount_positive.sql`
```sql
-- fails if this query returns any rows
select order_id, amount
from {{ ref('fct_orders') }}
where amount < 0
```

**A unit test** (dbt 1.8+) — in a YAML file
```yaml
unit_tests:
  - name: test_full_name_logic
    model: dim_customers
    given:
      - input: ref('stg_customers')
        rows:
          - {customer_id: 1, first_name: 'Ada',  last_name: 'Lovelace'}
    expect:
      rows:
        - {customer_id: 1, full_name: 'Ada Lovelace'}
```

**A snapshot (SCD2)** — `snapshots/customers_snapshot.sql`
```sql
{% snapshot customers_snapshot %}
{{ config(
    target_schema='snapshots',
    unique_key='customer_id',
    strategy='timestamp',
    updated_at='updated_at'
) }}
select * from {{ source('jaffle_shop', 'raw_customers') }}
{% endsnapshot %}
```

**A macro** — `macros/cents_to_dollars.sql`
```sql
{% macro cents_to_dollars(column_name, scale=2) %}
    round( {{ column_name }} / 100.0, {{ scale }} )
{% endmacro %}
```
```sql
-- used in a model
select order_id, {{ cents_to_dollars('amount_cents') }} as amount_usd
from {{ ref('stg_orders') }}
```

**Packages** — `packages.yml`
```yaml
packages:
  - package: dbt-labs/dbt_utils
    version: 1.3.0
  - package: calogica/dbt_expectations
    version: 0.10.4
```
```sql
-- dbt_utils surrogate key + date spine
select {{ dbt_utils.generate_surrogate_key(['order_id','line_id']) }} as line_sk, *
from {{ ref('stg_order_lines') }}
```

**A metric (Semantic Layer / MetricFlow)** — `models/marts/orders.yml`
```yaml
semantic_models:
  - name: orders
    model: ref('fct_orders')
    entities:
      - name: order_id
        type: primary
    dimensions:
      - name: order_date
        type: time
        type_params: {time_granularity: day}
    measures:
      - name: order_total
        agg: sum
        expr: amount

metrics:
  - name: revenue
    type: simple
    type_params:
      measure: order_total
```

---

## Q&A

### Basic

**Q: What is dbt and what does it actually do?**
dbt is the **transformation (T) layer** of ELT. You write transformations as SQL `SELECT` statements; dbt compiles them, works out the dependency order via `ref()`, wraps them in the right DDL, and runs them **inside your warehouse**. It also gives you tests, documentation, lineage, and version control. It does **not** move/ingest data and has **no compute engine of its own** — the warehouse does all the work.

**Q: What is a dbt model?**
A single `.sql` file containing exactly **one `SELECT` statement**. The filename becomes the object name. dbt turns it into a view or table (per its materialization) — you never write `CREATE`/`DROP`.

**Q: What's the difference between `ref()` and `source()`?**
`{{ source('sch','tbl') }}` points at **raw ingested tables** (the graph's entry points) declared in YAML. `{{ ref('model') }}` points at **another dbt model**. Both let dbt build the dependency DAG and insert correct, environment-aware relation names — so you never hard-code table names.

**Q: ELT vs ETL — where does dbt fit?**
dbt is **ELT**: data is Extracted and Loaded raw into the warehouse first (Fivetran/Airbyte), then dbt **Transforms** it in place. Classic ETL transforms *before* loading, on separate infra. Cheap cloud storage + elastic compute made ELT (and dbt) the standard.

**Q: What is a seed?**
A small **CSV** in `seeds/`, version-controlled and loaded via `dbt seed`. For static lookup data (country codes, category mappings) — not for large or often-changing datasets.

**Q: dbt Core vs dbt Cloud?**
**Core** is the free open-source CLI you orchestrate yourself. **Cloud** is the managed SaaS adding a scheduler, web IDE, CI, hosted docs, RBAC, and the Semantic Layer. Same transformation engine underneath.

**Q: What's `dbt build` vs `dbt run`?**
`dbt run` builds models only. `dbt build` runs **models + tests + seeds + snapshots together in DAG order**, stopping downstream models if an upstream test fails — the recommended production command.

### Intermediate

**Q: Explain the four materializations and when to use each.**
**view** — cheap, always-fresh, no storage; for staging/light logic. **table** — full rebuild each run; for heavy joins queried often. **incremental** — build once, then process only new/changed rows; for large fact/event tables. **ephemeral** — never built; inlined as a CTE into consumers; for small reusable logic you don't want cluttering the warehouse.

**Q: How do incremental models work and what strategies exist?**
On the first run dbt builds the full table. On later runs, code inside `{% if is_incremental() %}` filters to just the delta (e.g. `event_ts > max(event_ts) in {{ this }}`), and dbt writes it using a **strategy**: `append`, `merge` (upsert on `unique_key`), `delete+insert`, `insert_overwrite` (partition replace), or `microbatch` (time-batched). You use `--full-refresh` to rebuild from scratch when logic changes.

**Q: What kinds of tests does dbt support?**
**Generic** (`unique`, `not_null`, `accepted_values`, `relationships`) declared in YAML and reusable; **singular** — a `.sql` returning offending rows (0 rows = pass); **unit tests** — validate model *logic* against mocked inputs/expected outputs in CI.

**Q: What is a snapshot?**
A snapshot implements **SCD Type 2** on a mutable source: each `dbt snapshot` run detects changes (via `timestamp` or `check` strategy) and adds `dbt_valid_from`/`dbt_valid_to` so you can reconstruct historical state — critical because source systems overwrite rows in place.

**Q: What are Jinja and macros in dbt?**
dbt SQL is templated with **Jinja** (loops, conditionals, variables). **Macros** are reusable Jinja functions — the DRY mechanism for SQL. `ref`, `source`, `config`, `is_incremental` are built-in macros; you write your own for repeated logic.

**Q: What is `dbt-utils` and why use packages?**
Packages are shareable model/macro bundles installed via `packages.yml` + `dbt deps`. `dbt-utils` is the standard toolkit: `generate_surrogate_key`, `date_spine`, cross-database functions, and extra tests — so you don't reinvent common SQL patterns.

**Q: How does source freshness work?**
Declare a `loaded_at_field` and `warn_after`/`error_after` thresholds on a source. `dbt source freshness` checks the max load timestamp against those thresholds and warns/errors if raw data is stale — an early alarm for broken ingestion, independent of your models.

**Q: What is the recommended project structure?**
Three layers: **staging (`stg_`)** 1:1 with sources (rename/cast, views); **intermediate (`int_`)** reusable joins/business logic (ephemeral/views); **marts (`fct_`/`dim_`)** analytics-ready tables for BI. Modularity keeps logic DRY and lineage readable.

### Advanced

**Q: How does dbt build its DAG, and why does that matter?**
Every `ref()`/`source()` call is recorded during parsing, producing a dependency graph stored in `manifest.json`. dbt **topologically sorts** it to run models in correct order and **parallelize** independent branches (`--threads`). Selectors like `state:modified+`, `stg_orders+`, and `+fct_orders` operate on this graph to run precise subsets — the foundation of Slim CI.

**Q: What is Slim CI / deferral and why is it valuable?**
Using the `manifest.json` from a prior production run as **state**, `dbt run --select state:modified+ --defer --state ./prod` builds **only the changed models and their descendants**, deferring unchanged upstream refs to the prod objects. This cuts CI from rebuilding the whole project to just the diff — fast, cheap PR checks.

**Q: What is the dbt Semantic Layer / MetricFlow?**
You define **semantic models** (entities, dimensions, measures) and **metrics** once in YAML. **MetricFlow** compiles requests into correct SQL at query time, so every BI tool and API gets the *same* definition of `revenue`, avoiding conflicting numbers across dashboards. It centralizes metric logic in the transformation layer where it's tested and versioned.

**Q: How do you handle schema changes in incremental models?**
The `on_schema_change` config: `ignore` (default older behavior), `append_new_columns` (add new cols, keep old), `sync_all_columns` (add + remove to match), or `fail`. For structural logic changes you still `--full-refresh`. On partitioned warehouses, `insert_overwrite` avoids `merge` scanning the whole table.

**Q: What are exposures and hooks?**
**Exposures** declare downstream consumers (dashboards, ML models) in YAML so lineage and `dbt build --select +exposure:name` extend into the BI layer. **Hooks** (`pre-hook`/`post-hook`, `on-run-start`/`on-run-end`) run arbitrary SQL around builds — e.g. `grant select` on new objects, vacuum, or logging to an audit table.

**Q: How does dbt behave differently across warehouses?**
Same SQL-first workflow, different **adapter** and capabilities. Snowflake/BigQuery/Databricks support native `merge` (default incremental). Redshift/Postgres historically use `delete+insert`. BigQuery/Spark favor `insert_overwrite` on partitions. Each adapter surfaces platform features via `config()` (BigQuery `partition_by`/`cluster_by`, Snowflake warehouse/cluster keys, Databricks Delta/Unity Catalog). Python models run on Snowpark/BigQuery-DataFrames/Databricks.

**Q: What's in `manifest.json` and why do tools care?**
It's the serialized project graph: every node (models, tests, sources, macros, exposures), its config, compiled SQL, and dependency edges. It powers lineage, the Semantic Layer, `--state` deferral, and third-party observability/catalog tools — it's the machine-readable representation of your entire warehouse logic.

### Scenario-based

**Q: A stakeholder says "the revenue number differs between two dashboards." How does dbt help?**
Root cause is usually the same metric defined differently in each BI tool. Move the definition into the **dbt Semantic Layer**: define `revenue` once as a metric on a semantic model, tested in CI, and have both dashboards query it through the Semantic Layer API. Now there is one governed definition — the numbers reconcile by construction.

**Q: Your `fct_events` table is 5 billion rows and full rebuilds cost too much. What do you do?**
Convert it to an **incremental** model keyed on `event_id` with an `is_incremental()` filter on `event_ts > max(event_ts)`. On BigQuery/Spark use `insert_overwrite` on a date partition (idempotent, cheap backfills); on Snowflake use `merge`. Consider the **microbatch** strategy for reliable time-windowed backfills. Keep a periodic `--full-refresh` for correctness after logic changes.

**Q: A dashboard broke because upstream data was late. How would you have caught it earlier?**
Add **source freshness** checks (`loaded_at_field` + `warn_after`/`error_after`) and run `dbt source freshness` in your schedule; alert on failures *before* models run. Declare the dashboard as an **exposure** so lineage shows what it depends on, and gate the production `dbt build` so downstream models don't run on stale/failed sources.

---

## Real-World Scenarios

### 1) End-to-end modern ELT: Fivetran → Snowflake → dbt → Airflow → BI
**Problem.** Marketing wants a trustworthy daily "customer 360" table in Looker; data comes from Salesforce, Stripe, and app events.
**Solution.** Fivetran lands raw tables in Snowflake. dbt models in three layers: `stg_salesforce_*`, `stg_stripe_*`, `stg_events_*` (views) → `int_customer_orders` (joins) → `dim_customers` / `fct_revenue` (tables). Declare all raw tables as **sources** with **freshness** checks; add `unique`/`not_null`/`relationships` tests; document columns and declare the Looker dashboard as an **exposure**. **Airflow** orchestrates: `dbt source freshness` → `dbt build` (a `DbtTaskGroup` via Cosmos) → refresh Looker. Slim CI on every PR rebuilds only changed models.
**Stack:** Fivetran, Snowflake, dbt, Airflow (Cosmos), Looker

### 2) Streaming meets batch: Kafka → Spark → Delta → dbt on Databricks
**Problem.** Clickstream events arrive continuously via Kafka; analysts need modeled, tested tables on the lakehouse without managing streaming SQL.
**Solution.** Spark Structured Streaming consumes Kafka and writes append-only **Delta** tables (bronze). dbt (`dbt-databricks`) takes over the **silver/gold** transforms: an **incremental** model with `insert_overwrite` on the event-date partition builds `fct_clickstream`; `dim_` marts join reference data. Unit tests validate sessionization logic; `dbt build` runs on a Databricks Job. dbt handles the batch modeling layer; Spark handles the streaming ingest — clean separation of concerns.
**Stack:** Kafka, Spark Structured Streaming, Delta Lake, Databricks, dbt

### 3) Historical accuracy: SCD2 with snapshots on BigQuery
**Problem.** The CRM overwrites a customer's `segment` in place, but Finance needs revenue attributed to the segment *as it was* at order time.
**Solution.** A dbt **snapshot** on the CRM source (`strategy='check'`, checking `segment`) records every change with `dbt_valid_from`/`dbt_valid_to`. `fct_orders` joins each order to the snapshot row valid at `order_date` (a range join), attributing revenue to the historically-correct segment. `dbt snapshot` runs before `dbt build` in the daily job. This reconstructs point-in-time truth a mutable source can't provide.
**Stack:** BigQuery, dbt (snapshots), Airflow

### 4) Governed metrics for self-serve analytics
**Problem.** Every team computes "active users" and "MRR" slightly differently; leadership doesn't trust the dashboards.
**Solution.** Model clean `fct_subscriptions` and `fct_activity` in dbt, then define **semantic models** and **metrics** (`mrr`, `active_users`) once via **MetricFlow**. BI tools and the metadata API query the **dbt Semantic Layer** so all consumers share tested, versioned definitions. Combined with CI unit tests on the underlying SQL, metric drift disappears and self-serve analytics becomes trustworthy.
**Stack:** Snowflake, dbt Cloud, Semantic Layer/MetricFlow, Tableau

---

## Cheat Sheet

**Core commands**
```bash
dbt run                 # build models
dbt test                # run tests
dbt build               # run + test + seed + snapshot (DAG order)  ← use this
dbt seed                # load CSV seeds
dbt snapshot            # capture SCD2 history
dbt source freshness    # check raw staleness
dbt deps                # install packages
dbt docs generate && dbt docs serve   # docs + lineage
dbt compile             # render SQL without running
```

**Node selection**
```bash
--select stg_orders          # one model
--select stg_orders+         # + all downstream
--select +fct_orders         # all upstream +
--select tag:finance         # by tag
--select state:modified+     # changed + downstream (Slim CI)
--exclude test_type:unit     # exclude
--defer --state ./prod       # reuse prod for unbuilt refs
```

**Jinja essentials**
```
{{ ref('model') }}          {{ source('sch','tbl') }}
{{ config(materialized='table') }}    {{ var('start_date') }}
{{ this }}                  {% if is_incremental() %} … {% endif %}
{{ dbt_utils.generate_surrogate_key([...]) }}
```

**Materializations:** `view` (light/fresh) · `table` (heavy/reused) · `incremental` (big delta) · `ephemeral` (inlined CTE)
**Incremental strategies:** `append` · `merge` · `delete+insert` · `insert_overwrite` · `microbatch`
**Generic tests:** `unique` · `not_null` · `accepted_values` · `relationships`
**Test types:** generic (YAML) · singular (`tests/*.sql`) · unit (mocked inputs)
**Layers:** `stg_` (staging/views) → `int_` (intermediate) → `fct_`/`dim_` (marts/tables)
**Core vs Cloud:** Core = free CLI, self-orchestrate · Cloud = scheduler + IDE + CI + Semantic Layer
**Key files:** `dbt_project.yml` · `profiles.yml` (creds) · `packages.yml` · `target/manifest.json` (the graph)
