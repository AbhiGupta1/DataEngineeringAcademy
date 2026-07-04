# Python for Data Engineering — Complete Study Guide

## Overview

Python is the **glue and control plane** of the modern data stack. It rarely does the heavy lifting itself — that's pushed down to a compute engine (Spark, a cloud warehouse, DuckDB) — but it writes the ingestion code, defines the orchestration DAGs (Airflow, Dagster, Prefect), enforces data contracts, performs light transforms, and packages jobs for deployment.

**The problem it solves:** connecting heterogeneous systems (REST APIs, databases, files, message queues, warehouses) with code that is *typed, observable, idempotent, restartable, and testable*. The senior-engineer skill is not "know pandas" — it's knowing **when to push work down** to an engine versus process in-process, and how to make ingestion survive crashes, rate limits, and bad data.

**Where it sits:** Python is the layer between sources and the warehouse/lake. Orchestrators call Python tasks; those tasks extract, validate, transform lightly, and load. dbt/Spark/warehouse SQL do the big transforms after landing.

**When to use / avoid:**
- **Use** Python for ingestion, orchestration glue, data contracts, custom API/connector logic, and single-node medium-data processing (DuckDB/Polars).
- **Avoid** doing distributed-scale compute in pure Python/pandas — push it to an engine. Avoid pandas for anything near or above RAM. Avoid ad-hoc scripts without contracts/tests in production.

---

## Core Concepts

### Engine selection (the single most important call)

| Tool | Model | Memory | Best for | Avoid when |
|------|-------|--------|----------|------------|
| **pandas** | single-node, eager, in-memory | ~5-10x data size | <1 GB, exploration, sklearn glue | near/above RAM; production ETL at scale |
| **Polars** | single-node, multi-threaded, Arrow, lazy | streaming, >RAM | speed on one node, larger-than-RAM | true multi-node scale |
| **DuckDB** | in-process OLAP SQL | out-of-core (spills) | SQL over Parquet/CSV/Arrow, no server | need a shared/persistent multi-user warehouse |
| **PySpark** | distributed, multi-node | cluster | data exceeds one big machine (100s GB–PB) | single-node medium data (overkill) |

**Rule of thumb (one node):** `<1 GB` → pandas/Polars · `1–50 GB` → Polars or DuckDB · `50–500 GB` → DuckDB (out-of-core) or warehouse · `>1 TB` → Spark / distributed warehouse.

### Memory-efficient processing

- **Generators** (`yield`) produce values lazily one at a time → **O(1) memory** regardless of dataset size. This is how you stream a 50 GB file or paginate an API without OOM.
- Generator expressions `(x for x in ...)` and `itertools` compose lazy pipelines.
- Polars **lazy** (`scan_*` + `.collect(streaming=True)` / `sink_parquet`) and DuckDB (disk spilling) give the same benefit at engine level.

### File formats

- **Parquet** — columnar, compressed, splittable, with column statistics → predicate & projection pushdown. 5-10x smaller than CSV. **The lake default.**
- **Arrow** — the in-memory columnar standard → **zero-copy** exchange between pandas/Polars/DuckDB/Spark/pyarrow.
- **CSV/JSON** — only at the edges (source ingest, human hand-off). Convert to Parquet immediately. Partition Parquet by date/region for pruning.

### Data contracts

- **Type hints** + `mypy` = static contracts between functions.
- **pydantic v2** = runtime contract on external data: validate/coerce/reject at the boundary, fail loud on bad data before it reaches the warehouse ("shift-left" data quality).

### Idempotency

A job may be re-run after a crash/replay and must yield the **same result, no duplicates**:
1. **Overwrite a partition** (delete-then-write) instead of append.
2. **MERGE/upsert** on a business key.
3. **Atomic writes** (write temp → rename/swap).
4. Track a **watermark/checkpoint** to resume, not restart from zero.

### Concurrency

| Model | GIL | Best for |
|-------|-----|----------|
| **threading** / `ThreadPoolExecutor` | released during IO | simple IO-bound ingestion (API/DB) |
| **asyncio** (`httpx`/`aiohttp`) | single thread, event loop | very high fan-out IO (1000s requests) |
| **multiprocessing** | separate processes/cores | CPU-bound work (parsing, compression) |

Ingestion is usually **IO-bound → threads or asyncio**, not processes.

---

## Architecture

```
                 ┌──────────────────────────────────────────────┐
                 │              ORCHESTRATOR                      │
                 │        Airflow / Dagster / Prefect            │
                 │   (schedules & retries Python tasks, DAG)     │
                 └───────────────────┬──────────────────────────┘
                                     │ triggers
        ┌────────────────────────────┼────────────────────────────┐
        ▼                            ▼                             ▼
  ┌───────────┐              ┌──────────────┐             ┌───────────────┐
  │  EXTRACT  │              │  VALIDATE     │             │     LOAD      │
  │ requests  │  raw bytes   │  pydantic     │  clean rows │ SQLAlchemy /  │
  │ Session   │─────────────▶│  contract     │────────────▶│ vendor conn   │
  │ paginate  │              │ (quarantine   │             │ bulk COPY /   │
  │ + retry   │              │  bad records) │             │ MERGE on key  │
  └─────┬─────┘              └──────────────┘             └──────┬────────┘
        │                    ┌──────────────┐                    │
   sources:                  │  TRANSFORM   │              ┌─────▼──────┐
   REST APIs                 │ DuckDB/Polars│              │ Warehouse  │
   databases                 │ (SQL/lazy,   │              │ Snowflake/ │
   files (S3)                │  out-of-core)│              │ BigQuery/  │
        │                    └──────────────┘              │ lake(S3)   │
        │                                                  └────────────┘
  ┌─────▼──────────────────────────────────────────────────────────────┐
  │ CROSS-CUTTING:  logging(JSON) · config/secrets · retries/backoff    │
  │                 idempotent writes · watermark · pytest · packaging  │
  └────────────────────────────────────────────────────────────────────┘
```

**Interaction flow:** the orchestrator schedules a Python task → EXTRACT paginates the source through a retrying Session → VALIDATE enforces the pydantic contract (quarantining bad rows) → optional TRANSFORM in DuckDB/Polars (out-of-core) → LOAD bulk-writes idempotently (partition overwrite / MERGE) → watermark advances only on commit. Logging, config/secrets, retries, and tests wrap every stage.

---

## Hands-on / Code

### Environment with uv (modern default)

```bash
uv init orders-etl && cd orders-etl
uv add polars pyarrow duckdb requests 'pydantic>=2' pydantic-settings tenacity
uv add --dev pytest ruff mypy
uv run python etl.py          # runs inside the project venv
uv sync --frozen              # CI: install exactly the lockfile (reproducible)
```

### Memory-flat streaming pipeline

```python
import json
from itertools import islice

def read_records(path):
    with open(path) as f:
        for line in f:                 # lazy: one line in memory
            yield json.loads(line)

records = read_records("events.jsonl")
valid   = (r for r in records if r.get("user_id"))   # generator, O(1) mem
batch   = list(islice(valid, 10_000))                # pull one batch
```

### DuckDB: SQL over Parquet, out-of-core, no server

```python
import duckdb

df = duckdb.sql("""
    SELECT region, sum(amount) AS rev
    FROM read_parquet('s3://bucket/sales/*.parquet')
    WHERE order_date >= '2025-01-01'
    GROUP BY region
""").pl()                              # -> Polars DataFrame (zero-copy Arrow)
```

### Polars lazy (larger-than-RAM)

```python
import polars as pl

(pl.scan_parquet("data/*.parquet")     # lazy, no read yet
   .filter(pl.col("status") == "active")
   .group_by("country").agg(pl.col("revenue").sum())
   .sink_parquet("out.parquet"))       # streaming, optimized, all cores
```

### Writing partitioned Parquet with pyarrow

```python
import pyarrow as pa, pyarrow.parquet as pq

table = pa.Table.from_pylist(records)
pq.write_to_dataset(table, "lake/events",
                    partition_cols=["dt"], compression="zstd")

# Read back with pushdown (only needed columns + partitions)
t = pq.read_table("lake/events", columns=["user_id", "amount"],
                  filters=[("dt", "=", "2025-07-04")])
```

### Robust paginated API ingestion

```python
import requests
from requests.adapters import HTTPAdapter, Retry

session = requests.Session()
retries = Retry(total=5, backoff_factor=1,                 # 1,2,4,8,16s
                status_forcelist=[429, 500, 502, 503, 504],
                respect_retry_after_header=True)
session.mount("https://", HTTPAdapter(max_retries=retries))

def paginate(url, params):
    while url:
        r = session.get(url, params=params, timeout=30)    # always timeout
        r.raise_for_status()
        body = r.json()
        yield from body["results"]
        url = body.get("next")                             # cursor pagination
```

### Retry with exponential backoff + jitter (tenacity)

```python
from tenacity import (retry, stop_after_attempt, wait_exponential_jitter,
                      retry_if_exception_type)

@retry(stop=stop_after_attempt(5),
       wait=wait_exponential_jitter(initial=1, max=30),
       retry=retry_if_exception_type(ConnectionError),
       reraise=True)
def fetch(url):
    r = requests.get(url, timeout=20)
    r.raise_for_status()
    return r.json()
```

### pydantic v2 data contract

```python
from pydantic import BaseModel, Field, field_validator
from datetime import date

class Order(BaseModel):
    order_id: int
    amount: float = Field(gt=0)                # business rule as a type
    currency: str = Field(pattern="^[A-Z]{3}$")
    order_date: date

    @field_validator("currency")
    @classmethod
    def known(cls, v):
        assert v in {"USD", "EUR", "GBP"}
        return v

order = Order.model_validate(raw_json)         # raises ValidationError on bad data
```

### SQLAlchemy + warehouse bulk load

```python
from sqlalchemy import create_engine, text
engine = create_engine(URL, pool_size=5, pool_pre_ping=True)

with engine.begin() as conn:                   # transaction: commit/rollback
    rows = conn.execute(
        text("SELECT * FROM orders WHERE dt = :dt"),   # parameterized, safe
        {"dt": "2025-07-04"}).mappings().all()

# Bulk-load to Snowflake via the fast path, NOT row-by-row INSERTs
from snowflake.connector.pandas_tools import write_pandas
write_pandas(sf_conn, df, table_name="ORDERS")
```

### Structured JSON logging

```python
import logging, json, sys

class JsonFmt(logging.Formatter):
    def format(self, r):
        return json.dumps({"lvl": r.levelname, "msg": r.getMessage(),
                           "logger": r.name, "ts": self.formatTime(r)})

h = logging.StreamHandler(sys.stdout); h.setFormatter(JsonFmt())
logging.basicConfig(level=logging.INFO, handlers=[h])
log = logging.getLogger(__name__)
log.info("loaded batch", extra={"rows": 12000, "table": "orders"})
```

### Config & secrets with pydantic-settings

```python
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")   # .env is git-ignored
    warehouse_url: str          # from env WAREHOUSE_URL
    batch_size: int = 5000
    api_key: str                # secret injected via env, never in code

cfg = Settings()                # validates presence & types at startup
```

### Idempotent write (atomic partition swap)

```python
import os, shutil

def load_partition(df, dt):
    tmp = f"lake/orders/_tmp_{dt}"
    df.write_parquet(tmp)                      # write to temp first
    target = f"lake/orders/dt={dt}"
    shutil.rmtree(target, ignore_errors=True)
    os.replace(tmp, target)                    # atomic swap -> no duplicates
```

### Bounded concurrent ingestion (IO-bound)

```python
from concurrent.futures import ThreadPoolExecutor, as_completed

def ingest_all(urls):
    with ThreadPoolExecutor(max_workers=16) as pool:      # IO-bound
        futs = {pool.submit(fetch, u): u for u in urls}
        for f in as_completed(futs):
            try:
                yield f.result()
            except Exception as e:
                log.error("failed %s: %s", futs[f], e)     # isolate failures
```

### pytest on a pure transform

```python
import pandas as pd, pytest
from etl import clean_orders

@pytest.fixture
def raw():
    return pd.DataFrame({"amount": [10, -5, None], "ccy": ["USD"] * 3})

def test_drops_invalid_amounts(raw):
    out = clean_orders(raw)
    assert (out["amount"] > 0).all()           # business rule holds
    assert len(out) == 1                       # -5 and None removed
```

### Packaging as a runnable command

```toml
# pyproject.toml
[project]
name = "orders-etl"
version = "1.2.0"
dependencies = ["polars>=1.0", "pyarrow", "pydantic>=2"]

[project.scripts]
run-orders = "orders_etl.cli:main"     # installs a `run-orders` command

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"
```

---

## Q&A

### Basic

**Q: What role does Python play in a modern data platform?**
It's the control/glue layer: ingestion code, orchestration DAGs (Airflow/Dagster/Prefect), data contracts (pydantic), light transforms, and job packaging. Heavy compute is pushed down to an engine (Spark, warehouse, DuckDB).

**Q: When would you use pandas vs Polars?**
pandas for small data (<1 GB), exploration, and sklearn glue. Polars when you need speed or larger-than-RAM: multi-threaded, Arrow-backed, lazy optimizer with streaming — typically 5-30x faster.

**Q: What is DuckDB and when do you reach for it?**
An in-process OLAP SQL engine ("SQLite for analytics"). It queries Parquet/CSV/Arrow directly with pushdown, spills to disk (out-of-core), and needs zero infrastructure. Reach for it for medium-data SQL ETL without a warehouse.

**Q: Why use generators for data processing?**
They produce values lazily one at a time via `yield`, keeping memory constant regardless of dataset size — essential for streaming huge files or paginating APIs without OOM.

**Q: Why Parquet instead of CSV in a data lake?**
Parquet is columnar, compressed, and splittable with column statistics enabling projection/predicate pushdown. It's 5-10x smaller and much faster to scan. Use CSV/JSON only at ingest edges, then convert.

**Q: Why logging instead of print in pipelines?**
logging gives severity levels, per-module loggers, configurable handlers, structured/JSON output for log platforms, and context attachment (run_id, row counts). print offers none of this.

### Intermediate

**Q: How do you ingest a paginated API robustly?**
A requests Session (pooling), pagination as a generator (cursor/next or page/offset), a timeout on every call, `raise_for_status`, and an HTTPAdapter with Retry (backoff + status_forcelist for 429/5xx) that respects Retry-After.

**Q: How do you enforce a data contract in Python?**
Define a pydantic v2 model (types, ranges, patterns, validators). Validate every record with `model_validate`; it coerces valid data and raises a precise `ValidationError` on bad data at the boundary. Pair with `mypy` in CI.

**Q: Explain exponential backoff with jitter.**
Wait grows exponentially (1,2,4,8s) so a struggling service recovers; jitter adds randomness so many clients don't retry in lockstep (thundering herd). Always cap attempts and total elapsed time.

**Q: threading vs multiprocessing vs asyncio for ingestion?**
Ingestion is usually IO-bound: threading (ThreadPoolExecutor) for simplicity, asyncio (httpx/aiohttp) for very high fan-out — both benefit because the GIL is released during IO. multiprocessing only for CPU-bound work.

**Q: How do you keep an ETL job idempotent and restartable?**
Idempotent writes: overwrite the run's partition or MERGE/upsert on a key (not append), atomic write-then-rename. Track a watermark/checkpoint so a restart resumes rather than reprocessing everything.

**Q: How should config and secrets be managed?**
Separate config (paths, batch size) from secrets. Load config from env/TOML via pydantic-settings with validation. Never hardcode or commit secrets — pull from a secrets manager or injected env vars; git-ignored `.env` in dev. Rotate + least-privilege.

**Q: Safe, performant way to talk to a warehouse from Python?**
SQLAlchemy Core (or vendor connector) with pooling and `pool_pre_ping`, parameterized queries (never f-strings), transactions via `engine.begin()`. For loads, use the vendor bulk path (Snowflake COPY/write_pandas, BigQuery load jobs) — not row-by-row inserts.

**Q: Why is uv preferred over pip/Poetry now?**
uv (Astral, Rust) resolves/installs 10-100x faster, manages Python versions, reads pyproject.toml, and produces a lockfile — combining pip, virtualenv, pyenv, and Poetry. `uv sync --frozen` gives reproducible CI installs.

**Q: How do you unit-test an ETL pipeline?**
Separate pure transform functions from IO; test on tiny in-memory frames with fixtures + parametrize (nulls, dupes, timezones); mock external APIs/warehouses (responses, moto, testcontainers). Assert on schema and row counts; add a data-quality gate (pandera/Great Expectations/dbt tests).

### Advanced

**Q: Design a memory-flat pipeline for a file larger than RAM.**
Chain lazy stages: stream records (generator or Polars `scan_*` / DuckDB), transform lazily, write in batches. Polars `scan_parquet` + `sink_parquet` streams; DuckDB spills to disk; plain Python composes `yield`-based stages so only one batch is resident.

**Q: How do you avoid duplicates when an orchestrator retries a failed task?**
Make the write idempotent so a retry overwrites, not appends: overwrite the target partition, or stage + MERGE on a key. Use an atomic swap so partial writes are never visible. Store a run watermark so the retry recomputes exactly the same slice.

**Q: When does Spark actually beat DuckDB/Polars, and at what cost?**
Only when data truly exceeds one large machine (100s GB–PB) or you need cluster-wide shuffle. Costs: JVM/cluster overhead, shuffle, serialization, ops complexity. For single-node medium data, DuckDB/Polars are simpler and often faster — don't default to Spark.

**Q: How do you make concurrent ingestion both fast and safe?**
Bound concurrency (max_workers / asyncio semaphore) to respect rate limits and connection budgets. Wrap each unit in retry-with-backoff, isolate per-item failures (collect via `as_completed`), set timeouts, and ensure the downstream write is idempotent so partial retries don't corrupt output.

**Q: How do type hints and pydantic prevent bad data downstream?**
Type hints + mypy statically check contracts between functions. pydantic enforces them at runtime on external data: validates types/ranges/patterns and coerces/rejects at the boundary, so malformed records fail loud with a precise error instead of silently corrupting the warehouse.

**Q: Package and deploy a Python ETL job for Airflow on Kubernetes?**
Structure as an installable package (pyproject.toml, importable transforms, `[project.scripts]` CLI), pin deps via lockfile, build a wheel, and bake it + deps into a slim Docker image. Airflow's KubernetesPodOperator runs that image; config from env, secrets from a manager — no code changes between envs.

### Scenario-based

**Q: A nightly pandas job loading a growing table now OOMs on a 32 GB box. What do you change?**
Stop materializing everything in pandas. Use DuckDB to run the SQL directly over the Parquet with pushdown, or Polars lazy with `collect(streaming=True)`. Read only needed columns/partitions, process in batches, write partitioned Parquet. If it still exceeds one machine, move to a warehouse/Spark — but DuckDB/Polars on the same box usually fixes it.

**Q: An API ingestion randomly fails ~2% of runs with timeouts and 503s. How do you harden it?**
Retries with exponential backoff + jitter on 429/5xx and ConnectionError, a timeout on every request, respect Retry-After, bound concurrency to stay under rate limits. Make ingestion resumable via a cursor/watermark so a mid-run failure restarts from the last page, and make the load idempotent so a retried run doesn't duplicate. Log each retry.

**Q: Analysts report duplicate and malformed rows from your pipeline. Diagnose and fix.**
Two root causes: (1) non-idempotent writes — retries appended instead of overwriting → fix with partition overwrite or MERGE on a key plus atomic write. (2) no validation — add a pydantic/pandera contract at ingest that rejects/quarantines malformed rows and fails the run on breach. Add pytest coverage and a data-quality gate.

**Q: Ingest 500 REST endpoints hourly within a 10-minute window; a serial loop takes 40 minutes. Approach?**
Parallelize IO-bound calls: ThreadPoolExecutor (16-32 workers) or asyncio + httpx for higher fan-out, bounded by a semaphore to respect rate limits. Each call gets a timeout and retry-with-backoff; collect via `as_completed` and isolate per-endpoint failures. Write idempotently (partition per hour). Wall time collapses to the slowest few calls.

---

## Real-World Scenarios

### 1. Incremental API-to-Snowflake ingestion (Airflow)
**Problem:** Pull orders hourly from a paginated REST API into Snowflake without duplicates, surviving crashes and rate limits.
**Solution:** Read a stored watermark (last `order_id`/`updated_at`). Paginate as a generator through a retrying `requests.Session` (backoff + Retry-After, timeouts). Validate each record with a pydantic `Order` model; quarantine failures. Buffer to Parquet, then bulk-load via `write_pandas` into a stage and **MERGE on `order_id`** (idempotent). Advance the watermark only after a successful commit. Orchestrate in Airflow with task retries; structured JSON logs carry `run_id` + row counts.
**Stack:** Python · requests · pydantic · pyarrow · Snowflake · Airflow

### 2. Replacing an OOMing pandas job with DuckDB
**Problem:** A nightly pandas aggregation over 60 GB of daily Parquet OOMs on a 32 GB VM and runs for hours.
**Solution:** Point DuckDB at `read_parquet('lake/*.parquet')` with the group-by in SQL — column/partition pushdown + disk spilling keep memory bounded. `COPY` the result to partitioned Parquet; hand only the small final frame to pandas/Polars. Runtime drops to minutes with no OOM. The identical SQL later lifts to a warehouse if it ever exceeds one machine.
**Stack:** Python · DuckDB · pyarrow · Polars

### 3. High-fan-out concurrent extraction (Kafka-fed lake)
**Problem:** Ingest from 800 partner endpoints every 15 minutes; a serial loop overruns the window and one flaky partner aborts the run. Results feed a Kafka topic and land in the lake.
**Solution:** asyncio + httpx (or a bounded ThreadPoolExecutor) with a semaphore capping concurrency to respect rate limits. Each request has a timeout and tenacity retry (exponential backoff + jitter). Gather with per-item error isolation so one failing partner is logged and skipped, not fatal. Produce each record to Kafka and write hour-partitioned Parquet idempotently so a retry overwrites cleanly. Wall time collapses to the slowest handful of calls.
**Stack:** Python · asyncio · httpx · tenacity · Kafka · pyarrow

### 4. Contract-enforced, tested, packaged ETL (dbt downstream)
**Problem:** A loose ingestion script has no tests, leaks bad data, and deploys inconsistently across dev/prod.
**Solution:** Refactor into a package: pure transform functions (unit-tested with pytest fixtures/parametrize on tiny frames, IO mocked), a pydantic contract validating every record at the boundary, and pydantic-settings for env config with secrets from a manager. Manage deps with uv + lockfile; expose a CLI via `[project.scripts]`; build a wheel and bake it into a slim Docker image. Airflow's KubernetesPodOperator runs the same hermetic image everywhere; a pandera data-quality gate runs before load, and **dbt tests** validate the modeled layer downstream.
**Stack:** Python · pydantic · pytest · uv · Docker · Airflow · dbt

---

## Cheat Sheet

**Engine by data size (one node):** `<1 GB` pandas/Polars · `1–50 GB` Polars/DuckDB · `50–500 GB` DuckDB (out-of-core) · `>1 TB` Spark/warehouse

**Memory:** generators (`yield`) = O(1) mem · Polars `scan_* + collect(streaming=True)` · DuckDB spills to disk

**Formats:** Parquet (lake default, columnar, pushdown) · Arrow (zero-copy in-memory) · CSV/JSON edges only · partition by date

**API ingestion:** `Session` + pagination generator + `timeout=` on every call + `raise_for_status()` + Retry (429/5xx, backoff, Retry-After)

**Retries:** exponential backoff + **jitter** · retry transient (429/5xx/ConnectionError), fail fast on permanent (400/401) · `tenacity`

**Warehouse:** SQLAlchemy `pool_pre_ping` · **parameterized** SQL (never f-strings) · bulk path (COPY/write_pandas/load jobs), not row INSERTs

**Envs:** `uv init` / `uv add` / `uv sync --frozen` · commit the lockfile · isolate per project

**Contracts:** pydantic v2 `model_validate` at boundary · `Field(gt=0, pattern=...)` · mypy in CI

**Logging:** stdlib `logging`, JSON formatter, `getLogger(__name__)`, attach `run_id`/row counts — never `print`

**Secrets:** never commit · secrets manager / injected env · git-ignored `.env` in dev · rotate + least-privilege

**Idempotency:** overwrite partition or MERGE on key · atomic write→rename · track watermark to resume

**Concurrency:** IO-bound → threading/asyncio (GIL released on IO) · CPU-bound → multiprocessing · bound with pool/semaphore

**Testing:** pure transforms + pytest fixtures/parametrize · mock IO (responses/moto) · assert schema + counts · pandera/GE/dbt gate

**Packaging:** `pyproject.toml` + `[project.scripts]` entry point · wheel via uv/hatch · Docker slim base for hermetic deploy
