# Data Quality & Observability (Great Expectations) — Complete Study Guide

## Overview

**Data Quality (DQ)** is the discipline of measuring and enforcing that data is fit for its
purpose — correct, complete, timely, and trustworthy. **Data Observability** is the operational
layer on top: continuously monitoring pipelines so you *detect, alert, and root-cause* data
problems before they reach dashboards, ML features, or downstream partners.

The problem they solve is **garbage in, garbage out**. A pipeline can be green on every Airflow
task and every Spark stage yet silently ship wrong numbers: a partner changes a schema, an upstream
job double-loads a partition, a currency column arrives in cents instead of dollars, a nightly feed
lands 6 hours late. Orchestration tells you *the job ran*; data quality tells you *the data is
right*; observability tells you *when it stops being right*. The cost of a bad row grows the further
it travels — cheap to catch at ingest, expensive when it corrupts a finance report or an ML model in
production ("data downtime").

**Where it sits in a modern platform:** DQ checks are embedded *inside* the pipeline (Airflow tasks,
Spark jobs, dbt models) and act as **quality gates / circuit breakers** — if the data fails, the
pipeline stops rather than propagating bad data. Observability tools (Monte Carlo, Soda, Elementary)
sit *around* the warehouse, passively profiling tables and alerting on anomalies. **Great
Expectations (GX)** is the most widely used open-source DQ framework: you declare *Expectations*
about your data, bundle them into *Suites*, run them via *Checkpoints*, and publish human-readable
*Data Docs*.

**Use it when:** data feeds decisions, ML, or external contracts; multiple teams share tables;
sources are outside your control; or you've been burned by a silent data incident. **Avoid /
lighten up when:** throwaway exploratory data, a single-owner toy pipeline, or checks so expensive
they dominate runtime — in which case sample, run on a schedule, or check at a coarser grain.

## Core Concepts

### The six data-quality dimensions

| Dimension | Question it answers | Example check |
|-----------|--------------------|----------------|
| **Completeness** | Is data missing? | `email` not null > 99%; expected row count present |
| **Accuracy** | Does it reflect reality? | `age` between 0–120; amount matches source system |
| **Consistency** | Do related values agree? | `order.total == sum(line_items)`; same customer, same country across tables |
| **Timeliness** | Is it fresh enough? | Table updated within last 6h; `event_time <= now()` |
| **Uniqueness** | Are there duplicates? | `order_id` unique; no duplicate PK |
| **Validity** | Does it conform to rules/format? | `status` in allowed set; email regex; `currency` is ISO-4217 |

A seventh, **integrity** (referential — every FK resolves to a PK), is often added.

### Great Expectations building blocks

| Concept | What it is |
|---------|-----------|
| **Expectation** | A single, declarative, verifiable assertion about data — e.g. `expect_column_values_to_not_be_null`. Reads like English, runs as code. |
| **Expectation Suite** | A named collection of Expectations describing a dataset (e.g. `orders.warning`). Stored as JSON, versioned in git. |
| **Validator** | The object that runs a Suite against a *Batch* of data and returns results. Also used interactively to author Expectations. |
| **Data Context** | The entry point / project config (`great_expectations.yml`). Knows about Datasources, Stores, Suites, Checkpoints, Data Docs. |
| **Datasource / Data Asset / Batch** | Connection to where data lives (Pandas, Spark, Postgres, Snowflake…) → a table/query → a specific slice (a *Batch*) to validate. |
| **Checkpoint** | The production run unit: pairs a Batch with a Suite, validates, triggers *Actions* (update Data Docs, send Slack/email, store results). |
| **Data Docs** | Auto-generated HTML documentation + validation results — the shareable "data quality report" for humans. |

> **GX version note (2024–2025):** GX 1.0 reorganized the fluent API. Older tutorials use the
> V2/V3 "batch_kwargs" style; modern code uses fluent Datasources (`context.data_sources.add_*`)
> and `context.checkpoints`. This guide uses the 1.0 fluent style.

### The five pillars of data observability (Monte Carlo)

| Pillar | Watches for | Typical signal |
|--------|-------------|----------------|
| **Freshness** | Is the table up to date? | Time since last update exceeds normal cadence |
| **Volume** | Did the expected amount of data arrive? | Row count drops/spikes vs. historical band |
| **Schema** | Did the structure change? | Column added/dropped, type changed, order shifted |
| **Lineage** | What's upstream/downstream? | Maps blast radius of an incident; who's affected |
| **Quality** | Are the values right? | Null rates, distribution drift, uniqueness, ranges |

Observability = *broad, automatic, anomaly-based* monitoring (learns baselines, alerts on
deviation). DQ testing = *narrow, explicit, rule-based* assertions you write. You want **both**:
tests catch the failures you can predict; observability catches the ones you can't.

### DQ testing vs. observability vs. data contracts

| | Data quality tests | Data observability | Data contracts |
|-|-------------------|--------------------|-----------------|
| **Nature** | Explicit rules you write | Automatic anomaly detection | Agreement between producer & consumer |
| **Coverage** | What you thought of | Unknown-unknowns | Interface / schema + SLAs |
| **Runs** | In-pipeline (gate) | Around warehouse (monitor) | At produce time (enforce) |
| **Tools** | GX, dbt tests, Soda, Deequ, Pandera | Monte Carlo, Elementary, Soda | schema registry, dbt contracts, Protobuf/Avro |

## Architecture

### Where to run checks — ingest vs. transform vs. serve

```
 SOURCE            INGEST                 TRANSFORM              SERVE
 (APIs,   ──▶  [ landing / raw ]  ──▶  [ staging / marts ]  ──▶ [ BI / ML / API ]
  DBs,          │                       │                       │
  Kafka)        ▼                       ▼                       ▼
           SCHEMA + CONTRACT       BUSINESS-RULE            SLA / FRESHNESS
           checks (validity,       checks (accuracy,        checks (timeliness,
           schema, volume)         consistency, uniqueness) volume) + observability
              CIRCUIT BREAKER         QUALITY GATE            ANOMALY MONITOR
```

- **Ingest (raw):** cheapest place to reject bad data. Enforce **schema + data contract** —
  types, required columns, obvious validity (ranges, enums), volume/freshness. *Fail fast* so
  garbage never enters the warehouse.
- **Transform (staging/marts):** enforce **business rules** — referential integrity, cross-table
  consistency, uniqueness of business keys, reconciliation totals. Run as **quality gates** between
  dbt/Spark stages.
- **Serve:** verify the **SLA** the consumer depends on — freshness, completeness, row-count band —
  and run **observability** monitors continuously.

### Quality gate / circuit breaker pattern

```
  extract ──▶ load_raw ──▶  ✅ GX Checkpoint  ──▶ transform ──▶ publish
                                 │ fail
                                 ▼
                          STOP pipeline
                          (raise / short-circuit),
                          alert Slack, DON'T promote
                          bad data to prod tables
```

A **circuit breaker** halts the pipeline on failure so downstream never sees bad data. A softer
variant is **quarantine**: route failing rows to a dead-letter/quarantine table and continue with
the clean rows, then alert. GX/Soda/dbt all return a pass/fail that an Airflow task turns into a
`raise` (hard gate) or a branch (quarantine).

### GX component interaction

```
 Data Context (great_expectations.yml)
   ├── Datasource ──▶ Data Asset ──▶ Batch  (Pandas / Spark / SQL)
   ├── Expectation Suite (JSON in ExpectationStore)
   ├── Validator  = Batch × Suite  ─▶ ValidationResult
   ├── Checkpoint = Batch × Suite + Actions
   │        └── Actions: StoreValidationResult, UpdateDataDocs, Slack/Email/Opsgenie
   └── Stores (Expectations, Validations, Checkpoints) + Data Docs (HTML)
```

## Hands-on / Code

### Install & initialize

```bash
pip install great_expectations            # GX 1.x
# optional backends
pip install 'great_expectations[spark]' 'great_expectations[snowflake]'

python -c "import great_expectations as gx; gx.get_context()"   # creates project
```

### Author Expectations with a Validator (GX 1.0 fluent API)

```python
import great_expectations as gx

context = gx.get_context()                                  # Data Context

# 1) Datasource -> Asset -> Batch
ds = context.data_sources.add_pandas("orders_src")
asset = ds.add_dataframe_asset("orders")
batch = asset.add_batch_definition_whole_dataframe("all") \
             .get_batch(batch_parameters={"dataframe": df})

# 2) Build a Suite of Expectations
suite = context.suites.add(gx.ExpectationSuite(name="orders.warning"))
suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="order_id"))
suite.add_expectation(gx.expectations.ExpectColumnValuesToBeUnique(column="order_id"))
suite.add_expectation(gx.expectations.ExpectColumnValuesToBeBetween(
        column="amount", min_value=0, max_value=100000))
suite.add_expectation(gx.expectations.ExpectColumnValuesToBeInSet(
        column="status", value_set=["new", "paid", "shipped", "cancelled"]))
suite.add_expectation(gx.expectations.ExpectTableRowCountToBeBetween(
        min_value=1000, max_value=500000))

# 3) Validate interactively
results = batch.validate(suite)
print(results.success)          # True / False
```

### Checkpoint — the production run unit

```python
# Bind a Batch Definition + Suite into a Checkpoint with Actions
validation_def = context.validation_definitions.add(
    gx.ValidationDefinition(
        name="orders_vd",
        data=asset.add_batch_definition_whole_dataframe("all"),
        suite=suite,
    )
)

checkpoint = context.checkpoints.add(
    gx.Checkpoint(
        name="orders_checkpoint",
        validation_definitions=[validation_def],
        actions=[
            gx.checkpoint.actions.UpdateDataDocsAction(name="docs"),
            gx.checkpoint.actions.SlackNotificationAction(
                name="slack",
                slack_webhook="${SLACK_WEBHOOK}",
                notify_on="failure",
            ),
        ],
    )
)

result = checkpoint.run(batch_parameters={"dataframe": df})
context.build_data_docs()       # regenerate HTML report
assert result.success, "Data quality gate FAILED"
```

### GX with Spark (validate a big DataFrame)

```python
ds = context.data_sources.add_spark("spark_src")
asset = ds.add_dataframe_asset("events")
batch = asset.add_batch_definition_whole_dataframe("all") \
             .get_batch(batch_parameters={"dataframe": spark_df})
result = batch.validate(suite)          # runs distributed via Spark
```

### Soda Core — YAML checks (alternative, lightweight)

```yaml
# checks/orders.yml
checks for orders:
  - row_count between 1000 and 500000
  - missing_count(order_id) = 0
  - duplicate_count(order_id) = 0
  - invalid_percent(status) < 1%:
      valid values: [new, paid, shipped, cancelled]
  - freshness(created_at) < 6h
  - failed rows:
      fail query: SELECT * FROM orders WHERE amount < 0
```

```bash
soda scan -d snowflake -c configuration.yml checks/orders.yml
```

### dbt tests — schema + custom

```yaml
# models/marts/schema.yml
models:
  - name: fct_orders
    config:
      contract: { enforced: true }     # data contract: types must match
    columns:
      - name: order_id
        data_type: integer
        tests: [unique, not_null]
      - name: status
        data_type: varchar
        tests:
          - accepted_values: { values: ['new','paid','shipped','cancelled'] }
      - name: customer_id
        tests:
          - relationships: { to: ref('dim_customers'), field: customer_id }
```

```bash
dbt test --select fct_orders        # gate: non-zero exit if any test fails
# packages: dbt-expectations (GX-style), dbt_utils, elementary (observability)
```

### Amazon Deequ — constraints & suggestions (Spark/Scala or PyDeequ)

```python
from pydeequ.checks import Check, CheckLevel
from pydeequ.verification import VerificationSuite

check = (Check(spark, CheckLevel.Error, "orders_dq")
         .hasSize(lambda s: s >= 1000)
         .isComplete("order_id")
         .isUnique("order_id")
         .isNonNegative("amount")
         .isContainedIn("status", ["new","paid","shipped","cancelled"]))

result = (VerificationSuite(spark)
          .onData(orders_df)
          .addCheck(check)
          .run())          # returns per-constraint pass/fail metrics
```

### Pandera — schema-as-code for DataFrames

```python
import pandera as pa
from pandera import Column, Check

schema = pa.DataFrameSchema({
    "order_id": Column(int, unique=True, nullable=False),
    "amount":   Column(float, Check.ge(0)),
    "status":   Column(str, Check.isin(["new","paid","shipped","cancelled"])),
})
validated_df = schema.validate(df, lazy=True)   # raises SchemaErrors with all failures
```

### Great Expectations inside Airflow (circuit breaker)

```python
from airflow.decorators import dag, task
import great_expectations as gx, pendulum

@dag(schedule="@daily", start_date=pendulum.datetime(2024,1,1,tz="UTC"), catchup=False)
def orders_etl():
    @task
    def load_raw(): ...            # land raw partition

    @task
    def quality_gate():
        ctx = gx.get_context()
        result = ctx.checkpoints.get("orders_checkpoint").run()
        if not result.success:     # CIRCUIT BREAKER: stop before transform
            raise ValueError("DQ gate failed — halting pipeline")

    @task
    def transform(): ...           # only runs if gate passed

    load_raw() >> quality_gate() >> transform()

orders_etl()
# (Astronomer's GreatExpectationsOperator wraps this pattern natively.)
```

## Q&A

### Basic

**Q: What is data quality and why does it matter?**
A: Data quality is how *fit for purpose* data is — correct, complete, consistent, timely, unique,
valid. It matters because decisions, ML models, and reports are only as good as the data behind them
("garbage in, garbage out"). A pipeline can succeed technically while shipping wrong numbers; DQ
checks catch that. The later a bad row is caught, the more expensive it is ("data downtime").

**Q: What are the six data-quality dimensions?**
A: **Completeness** (nothing missing), **Accuracy** (matches reality), **Consistency** (related
values agree), **Timeliness** (fresh enough), **Uniqueness** (no duplicates), **Validity** (conforms
to format/rules). Integrity (referential) is a common seventh.

**Q: What is Great Expectations?**
A: The most popular open-source Python framework for data quality. You declare *Expectations*
(readable assertions like `expect_column_values_to_not_be_null`), group them into *Suites*, run them
via *Checkpoints*, and publish results as HTML *Data Docs*. It validates Pandas, Spark, and SQL data.

**Q: What is an Expectation?**
A: A single declarative, verifiable assertion about data — e.g. "the `amount` column values are
between 0 and 100000". It reads like English but executes as code and returns pass/fail with
observed metrics (like how many rows violated it).

**Q: What is an Expectation Suite?**
A: A named collection of Expectations that together describe a dataset (e.g. `orders.warning`).
Stored as JSON and versioned in git, so your data's "definition of correct" lives beside your code.

**Q: What are Data Docs?**
A: Auto-generated HTML documentation and validation results — the human-readable "data quality
report" GX renders after each run. Non-engineers can open them to see what passed, what failed, and
by how much.

**Q: What is a Checkpoint?**
A: The production run unit in GX. It pairs a Batch of data with a Suite, validates it, and fires
*Actions* — update Data Docs, send a Slack/email alert, store the result. It's what you call from
Airflow/cron.

**Q: What is data observability?**
A: Continuous, mostly automatic monitoring of data pipelines to detect, alert, and root-cause data
issues. Where DQ tests are explicit rules you write, observability learns baselines and flags
anomalies — catching problems you didn't think to test for.

**Q: What are the five pillars of data observability?**
A: **Freshness**, **Volume**, **Schema**, **Lineage**, **Quality** (Monte Carlo's framing).
Freshness = is it up to date; Volume = did the right amount arrive; Schema = did structure change;
Lineage = what's up/downstream (blast radius); Quality = are the values right.

### Intermediate

**Q: What's the difference between a Validator and a Checkpoint?**
A: A **Validator** is the interactive object you use to author Expectations and run a Suite against
one Batch, returning results in code. A **Checkpoint** is the *production* wrapper: it bundles Batch
+ Suite + Actions (docs, alerts, storing results) so you can run the same validation repeatedly and
reliably from a scheduler.

**Q: What is the Data Context?**
A: The entry point and configuration hub of a GX project (`great_expectations.yml`). It knows your
Datasources, Stores (where Suites/results live), Checkpoints, and Data Docs settings.
`gx.get_context()` returns it and is the first call in almost any GX script.

**Q: Data quality testing vs. data observability — when do you use each?**
A: Testing = explicit, rule-based, in-pipeline gates for failures you can predict (nulls,
duplicates, ranges). Observability = automatic, anomaly-based monitoring around the warehouse for
the unknown-unknowns (a table that suddenly stops updating, a volume drop). Mature teams run both.

**Q: What is a data contract?**
A: A formal, enforced agreement between a data *producer* and *consumer* about the interface —
schema (columns, types), semantics, and SLAs (freshness, volume). It shifts DQ *left*: the producer
guarantees the shape, so consumers don't defensively clean. Enforced via schema registries
(Avro/Protobuf), dbt model contracts, or validation at publish time.

**Q: What is schema enforcement and where does it happen?**
A: Rejecting or failing data whose structure (columns/types/order) doesn't match the expected
schema. It happens at write time in schema-on-write stores (Delta Lake's schema enforcement,
warehouse column types), at ingest via a schema registry (Kafka + Avro), or in dbt via
`contract: enforced: true`. It's the cheapest, most fundamental contract check.

**Q: Where should you run DQ checks — ingest, transform, or serve?**
A: All three, with different focus. **Ingest:** schema + contract + validity + volume — fail fast so
garbage never enters. **Transform:** business rules, referential integrity, cross-table consistency,
reconciliation. **Serve:** SLA checks (freshness, completeness, volume) + continuous observability.
Catch as early as possible; verify again at the consumer boundary.

**Q: What is a quality gate / circuit breaker in a pipeline?**
A: A validation step that halts the pipeline when data fails, so bad data never propagates
downstream. In Airflow it's a task that runs a Checkpoint and `raise`s on failure (hard gate) or
branches to quarantine failing rows (soft gate). It converts "silent bad data" into "loud failed
job."

**Q: How do freshness, volume, and schema monitoring work?**
A: **Freshness:** compare `max(updated_at)` or table load time against expected cadence; alert if
stale. **Volume:** track row counts over time and flag drops/spikes outside a historical band (or
z-score/std-dev). **Schema:** snapshot columns/types and diff each run; alert on
added/dropped/retyped columns. Observability tools automate all three with learned baselines.

**Q: How does Soda Core differ from Great Expectations?**
A: Soda uses concise **YAML** checks (SodaCL) executed against SQL/warehouse data — lighter to
author and very warehouse-native. GX is Python-first, richer (interactive authoring, Data Docs, many
built-in Expectations), and supports Pandas/Spark/SQL. Soda is often faster to adopt; GX is more
extensible.

**Q: What are dbt tests and how do they fit?**
A: SQL-based assertions co-located with dbt models. Built-in generic tests (`unique`, `not_null`,
`accepted_values`, `relationships`) plus packages (`dbt-expectations`, `dbt_utils`). `dbt test`
returns non-zero on failure, acting as a quality gate in the transform layer. Elementary adds
observability on top.

**Q: What is Amazon Deequ?**
A: A Spark-based (Scala, with PyDeequ for Python) library for defining "unit tests for data" as
constraints — completeness, uniqueness, ranges, size. It computes metrics in a single distributed
pass and can *suggest* constraints from profiling. Built for very large datasets on Spark/EMR.

**Q: What is Pandera?**
A: A Python library for **schema-as-code** validation of Pandas (and Spark/Polars) DataFrames. You
define column types, nullability, uniqueness, and value checks, then `schema.validate(df)`. Great
for validating inputs/outputs inside Python data code and pipelines.

### Advanced

**Q: How do you make DQ checks performant on huge tables?**
A: Push checks to the engine (Spark/warehouse SQL) so they run distributed, not in Python memory;
validate incrementally on the new partition only (not full table); sample for expensive
distribution checks; compute many metrics in one pass (Deequ's model); and schedule heavyweight
profiling separately from the blocking gate. GX + Spark and Soda/dbt-in-warehouse all keep
computation next to the data.

**Q: Warning vs. blocking Expectations — how do you tier severity?**
A: Not every failure should stop the pipeline. Split into a **blocking/error** Suite (nulls in PK,
schema break, referential integrity — these `raise`) and a **warning** Suite (mild distribution
drift, a rare invalid value — these alert but let the job continue, sometimes quarantining bad
rows). Soda has `warn`/`fail` levels; dbt has `severity: warn|error`; GX you split into two Suites
or two Checkpoints.

**Q: How do you monitor for anomalies vs. writing static thresholds?**
A: Static thresholds (row_count > 1000) are simple but brittle — they miss seasonality and need
manual tuning. Anomaly detection learns the historical distribution (moving average, std-dev/z-score,
seasonal models) and flags deviations relative to *normal for this table and day*. Observability
platforms (Monte Carlo, Elementary, Soda anomaly checks) do this automatically; roll-your-own can
store metrics in a table and compare against a rolling window.

**Q: How do data contracts prevent incidents at the source?**
A: By enforcing the interface *before* data is produced/published: a schema registry rejects a
Kafka message that violates the Avro schema; a CI check fails a PR that would break a downstream
consumer; dbt contracts fail the build if a model's columns/types drift. This shifts DQ left — the
producer catches breakage instead of every consumer discovering it in production.

**Q: How does lineage help incident response?**
A: When a table fails a freshness or quality check, lineage answers "what's the blast radius?" — it
maps every downstream dashboard, model, and table that depends on the broken one, and traces
*upstream* to find the root cause (which source or job actually broke). It turns a vague "numbers
look off" into a scoped, ranked list of impacted assets and a likely culprit.

**Q: What's the difference between schema-on-read and schema enforcement?**
A: Schema-on-read (raw data lakes, JSON) defers structure to query time — flexible but bad data
slips in undetected. Schema enforcement (Delta Lake, warehouse types, contracts) rejects
non-conforming writes at ingest. Modern lakehouses use enforcement plus **schema evolution**
(controlled, explicit changes) to get both flexibility and safety.

**Q: How do you avoid alert fatigue in observability?**
A: Tier severity (block vs. warn), route by ownership (alert the team that owns the asset),
deduplicate/group related alerts (one upstream break shouldn't fire 40 downstream alarms — use
lineage), suppress during known maintenance, and tune anomaly sensitivity. An unactioned alert is
noise; the goal is *few, high-signal, owned* alerts.

**Q: How do you validate streaming data (Kafka)?**
A: Enforce a schema at the boundary with a **schema registry** (Confluent + Avro/Protobuf) so
malformed events are rejected on produce. Route validation failures / poison messages to a
**dead-letter queue**. For value-level and volume/freshness checks, validate micro-batches in the
consumer (Spark Structured Streaming + GX/Deequ) or check the landed table on a schedule. You can't
easily "stop the stream," so quarantine + alert replaces the hard circuit breaker.

### Scenario-based

**Q: A partner's daily CSV silently changed a column from cents to dollars, and revenue reports
were wrong for a week. How do you prevent recurrence?**
A: Add layered checks at **ingest**: a validity/range Expectation on `amount` (e.g. expected daily
median within a learned band), a **volume/aggregate reconciliation** against the previous day, and a
**data contract** with the partner on units/schema. Make it a **circuit breaker** so the pipeline
halts and alerts instead of publishing. Add an observability monitor on the revenue metric's
distribution to catch the class of "values shifted 100×" that static null checks miss.

**Q: Your nightly dbt build passes but the CEO dashboard is stale — how do you catch it?**
A: The dbt tests validate *content* but not *arrival*. Add **freshness monitoring**: a check that
`max(updated_at)` on the mart is within the SLA (e.g. 6h), run independently of the build (so it
fires even if the build didn't run). dbt has `sources: freshness`; Soda/Elementary/Monte Carlo
monitor it continuously. Alert the dashboard owner, not just the data team.

**Q: A GX Checkpoint is flagging thousands of rows as invalid, blocking the pipeline nightly — but
some failures are legitimate edge cases. What do you do?**
A: Don't blanket-disable the gate. Split severity: keep hard-blocking Expectations only for
integrity-critical rules; move the noisy edge-case checks to a **warning** Suite that alerts but
doesn't halt, and **quarantine** the failing rows to a side table for review while clean rows
proceed. Then tighten: fix genuine data issues at the source, adjust Expectation thresholds to
reality (`mostly=0.99`), and add a data contract so the edge cases stop arriving.

**Q: You need one framework to cover Pandas dev, Spark production jobs, and a Snowflake warehouse.
What's the play?**
A: **Great Expectations** covers all three backends with the *same* Suites (Pandas Datasource in
dev, Spark Datasource for big jobs, SQL Datasource for Snowflake). For warehouse-native checks with
less code, layer **Soda** or **dbt tests + Elementary** on Snowflake, and use **Deequ/PyDeequ** if a
Spark job needs single-pass metrics on billions of rows. Store Suites in git so the same definition
of "correct" runs everywhere.

## Real-World Scenarios

### 1) Ingest circuit breaker: Kafka → S3 → Snowflake with GX gate

**Problem:** A Kafka topic sinks hourly to S3, then loads into Snowflake. Occasionally an upstream
producer ships malformed events (missing keys, bad enums) that corrupt the warehouse.

**Solution:** Enforce an **Avro schema in the Confluent schema registry** so structurally broken
events are rejected on produce and routed to a **dead-letter topic**. On landing, an Airflow
`@hourly` DAG runs a **GX Checkpoint** (Spark Datasource over the S3 Parquet) asserting completeness,
enum validity, and a volume band vs. the prior 24h. On failure the task `raise`s — the **circuit
breaker** — so the Snowflake `COPY` never runs; Slack alerts fire and Data Docs update. Clean hours
proceed automatically.
**Stack:** Kafka, Confluent Schema Registry, Spark, S3, Great Expectations, Airflow, Snowflake.

### 2) Transform-layer quality gates with dbt + Elementary

**Problem:** A dbt project builds finance marts. Duplicate business keys and broken FKs occasionally
slip through, and stakeholders find out from wrong dashboards.

**Solution:** Add **dbt tests** on models: `unique`/`not_null` on keys, `relationships` for FKs,
`accepted_values` for enums, `dbt-expectations` for ranges, and `contract: enforced: true` for
schema. `dbt build` runs models and tests together — a failing test **fails the build** (quality
gate) so bad marts aren't promoted. Layer **Elementary** for observability: it stores test results
and table metrics over time, surfaces freshness/volume anomalies, and renders a report — closing the
gap between "tests I wrote" and "anomalies I didn't predict."
**Stack:** dbt, dbt-expectations, Elementary, Snowflake/BigQuery, Airflow.

### 3) Big-data validation on Spark with Deequ + quarantine

**Problem:** A daily 5-billion-row event table must be validated without blowing up runtime, and you
can't discard a whole day for a few bad rows.

**Solution:** Use **PyDeequ** to compute completeness, uniqueness, and range constraints in a
**single distributed pass** (far cheaper than many separate scans). Rows failing hard rules are
**quarantined** to a dead-letter Delta table; clean rows continue to the curated table. Deequ's
metric repository stores per-day metrics so you can **anomaly-detect** volume/null-rate drift over
time. A summary Checkpoint result gates the *publish* step, while the bulk of data flows via
quarantine rather than an all-or-nothing halt.
**Stack:** Spark, PyDeequ, Delta Lake, Airflow.

### 4) End-to-end observability with data contracts

**Problem:** A platform team owns 300+ tables across many producers; incidents are frequent and
root-causing them takes hours.

**Solution:** Establish **data contracts** at each producer boundary — schema + freshness/volume
SLAs enforced in CI and at publish (schema registry / dbt contracts) so breakage is caught *before*
production. Deploy an **observability platform** (Monte Carlo or Soda) across the warehouse for the
**five pillars**: automatic freshness, volume, schema-change, quality anomaly detection, plus
**lineage** to compute blast radius and pinpoint the upstream culprit. Alerts route by asset
ownership; severity tiers and alert grouping (via lineage) prevent fatigue. Contracts stop known
breakage; observability catches the unknown; lineage makes both fast to resolve.
**Stack:** dbt contracts, Confluent Schema Registry, Monte Carlo / Soda, Airflow, Snowflake.

## Cheat Sheet

**Six DQ dimensions:** Completeness · Accuracy · Consistency · Timeliness · Uniqueness · Validity
(+ Integrity).

**Five observability pillars (Monte Carlo):** Freshness · Volume · Schema · Lineage · Quality.

**GX vocabulary:**
- **Expectation** = one assertion · **Suite** = collection of Expectations · **Validator** = runs a
  Suite on a Batch · **Checkpoint** = Batch + Suite + Actions (prod run) · **Data Context** = project
  config entry point · **Data Docs** = HTML report · **Datasource→Asset→Batch** = where/what/slice.

**Common Expectations:**
`expect_column_values_to_not_be_null` · `..._to_be_unique` · `..._to_be_between` · `..._to_be_in_set`
· `..._to_match_regex` · `expect_table_row_count_to_be_between` · `expect_table_columns_to_match_set`
· `expect_column_values_to_be_of_type`.

**Tool picker:**
- **Great Expectations** — Python, Pandas/Spark/SQL, Data Docs, rich & extensible.
- **Soda Core** — concise YAML (SodaCL), warehouse-native, fast to adopt, built-in freshness/anomaly.
- **dbt tests** — SQL assertions inside dbt (`unique`/`not_null`/`accepted_values`/`relationships`),
  gate via `dbt test/build`; `dbt-expectations`, Elementary for observability.
- **Amazon Deequ / PyDeequ** — Spark, single-pass metrics on billions of rows, constraint suggestion.
- **Pandera** — schema-as-code for DataFrames inside Python.
- **Monte Carlo / Soda** — full observability platforms (5 pillars + lineage).

**Where to check:** Ingest = schema/contract/validity/volume (fail fast) · Transform = business
rules/integrity/consistency · Serve = freshness/SLA + observability.

**Patterns:** **Circuit breaker** = halt on failure (`raise`) · **Quarantine** = route bad rows to
dead-letter, continue clean · **Data contract** = enforce schema+SLA at producer (shift left) ·
**Severity tiers** = block vs. warn to avoid alert fatigue.

**GX quickstart:**
```bash
pip install great_expectations
```
```python
import great_expectations as gx
ctx = gx.get_context()
result = ctx.checkpoints.get("orders_checkpoint").run()
assert result.success        # circuit breaker
```
