window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "python",
    level: "beginner",
    title: "Streaming a 50 GB JSONL file without OOM",
    problem: "You must count events per <code>user_id</code> in a 50 GB newline-delimited JSON file on a box with 16 GB RAM. A colleague's <code>pd.read_json(path, lines=True)</code> crashes with a MemoryError. How do you process it and why does your approach stay within memory?",
    solution: "Never materialize the whole file. Iterate the file object line-by-line (it is already a lazy iterator) and <code>yield json.loads(line)</code> from a generator, so only <b>one record is resident at a time</b> — O(1) memory regardless of file size. Accumulate counts into a <code>collections.Counter</code>, which grows only with the number of distinct users, not the row count. <ul><li>The gotcha: any step that builds a <code>list(...)</code> or a full DataFrame re-introduces the OOM — keep the whole pipeline lazy (generator expressions, <code>itertools</code>).</li><li>If you need SQL-style aggregation, point DuckDB at the file instead and let it spill to disk.</li></ul>",
    stack: ["Python", "json"]
  },
  {
    topic: "python",
    level: "beginner",
    title: "Choosing the engine for 8 GB on a laptop",
    problem: "You have 8 GB of Parquet and need a group-by aggregation on your 16 GB laptop, fast, with no infrastructure. A teammate suggests spinning up a Spark cluster. Is that right, and what would you actually use?",
    solution: "Spark is the wrong tool here — cluster/JVM overhead, shuffle, and ops complexity are pure cost for data that fits comfortably on one node. Use <b>DuckDB</b> (SQL directly over the Parquet with predicate/projection pushdown) or <b>Polars lazy</b> for a single-node, multi-threaded, Arrow-backed run that finishes in seconds. <ul><li>Rule of thumb: reach for Spark only when data truly exceeds one big machine (100s of GB–PB) or you need cross-node shuffle.</li><li>Gotcha: don't default to pandas either — at 8 GB its ~5–10x memory blowup risks OOM; DuckDB/Polars stream and stay bounded.</li></ul>",
    stack: ["Python", "DuckDB", "Polars"]
  },
  {
    topic: "python",
    level: "beginner",
    title: "The bare requests.get that hung the DAG",
    problem: "An Airflow task calling <code>requests.get(url)</code> hung for 6 hours overnight and blocked the whole DAG until someone killed it. The endpoint had stalled without closing the connection. What single change prevents this class of failure, and what else should a production HTTP call include?",
    solution: "Always pass a <b>timeout</b> — <code>requests.get(url, timeout=30)</code>. Without it, requests waits <i>forever</i> on a stalled socket. That is the one non-negotiable fix. Beyond that, production ingestion should use a <code>Session</code> (connection pooling + shared headers), call <code>raise_for_status()</code>, and mount an <code>HTTPAdapter</code> with a <code>Retry</code> policy for 429/5xx. <ul><li>Gotcha: a connect timeout and a read timeout are different; pass a tuple <code>timeout=(5, 30)</code> to bound both.</li><li>Set the DAG task's own <code>execution_timeout</code> as a backstop.</li></ul>",
    stack: ["Python", "requests", "Airflow"]
  },
  {
    topic: "python",
    level: "beginner",
    title: "Parquet vs CSV for the landed lake",
    problem: "A pipeline lands raw extracts as gzipped CSV. Analysts complain queries that only need 3 of 60 columns still scan the entire file and are slow. Storage cost is also climbing. What format do you switch to and what specifically improves?",
    solution: "Convert to <b>Parquet</b> (compressed, e.g. zstd) as soon as the data is past the ingest edge. Parquet is <b>columnar</b>, so a query touching 3 columns reads only those 3 (projection pushdown) instead of every byte; its per-column statistics also enable <b>predicate pushdown</b> to skip row groups. It is typically 5–10x smaller than CSV and far faster to scan. <ul><li>Partition by a common filter key (e.g. <code>dt=YYYY-MM-DD</code>) so date-scoped queries prune whole directories.</li><li>Gotcha: keep CSV/JSON only at the very edges (source ingest, human hand-off) — never as the queryable store.</li></ul>",
    stack: ["Python", "pyarrow", "Parquet"]
  },
  {
    topic: "python",
    level: "beginner",
    title: "Validating records at the boundary with pydantic",
    problem: "Bad rows (negative amounts, malformed currency codes, missing IDs) periodically reach the warehouse and cause a costly downstream incident days later. You want to stop them at ingest. How do you enforce the schema and business rules in Python?",
    solution: "Declare a <b>pydantic v2</b> model as the data contract: types plus rules (<code>amount: float = Field(gt=0)</code>, <code>currency: str = Field(pattern='^[A-Z]{3}$')</code>, validators for enumerated values). Call <code>Model.model_validate(raw)</code> on every incoming record; it coerces valid data and raises a precise <code>ValidationError</code> on bad data — <b>failing loud at the boundary</b> instead of silently corrupting the warehouse. This is shift-left data quality. <ul><li>Quarantine rejects to a dead-letter path rather than dropping them silently, so nothing is lost.</li><li>Pair with <code>mypy</code> in CI to catch type errors statically before runtime.</li></ul>",
    stack: ["Python", "pydantic"]
  },
  {
    topic: "python",
    level: "beginner",
    title: "logging instead of print in a scheduled job",
    problem: "A scheduled job uses <code>print()</code> for status. When it fails at 3am, the on-call engineer can't filter noise, has no severity, run_id, or row counts, and can't query the output in Datadog. How should the job emit signals instead?",
    solution: "Use the stdlib <code>logging</code> module: configure once at the entry point, get a per-module logger via <code>logging.getLogger(__name__)</code>, and emit <b>structured JSON</b> so logs are queryable in Datadog/CloudWatch/Splunk. Attach context (<code>run_id</code>, table, batch, row counts) so a page is actionable. Use levels deliberately: INFO for milestones, WARNING for recoverable, ERROR for failures. <ul><li>Gotcha: <code>print</code> has no levels, no routing, no structure — it can't be filtered or shipped.</li><li>Log the <i>shape</i> of a failure (which record/batch) so root cause is obvious without a re-run.</li></ul>",
    stack: ["Python", "logging"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "python",
    level: "intermediate",
    title: "Incremental API-to-warehouse ingestion",
    problem: "Pull orders hourly from a paginated REST API and land them in Snowflake without duplicates, surviving crashes and rate limits. The API is cursor-paginated and enforces 429s. How do you make it exactly-once-effective and restartable?",
    solution: "Read a stored <b>watermark</b> (last <code>updated_at</code>/<code>order_id</code>) and paginate as a generator through a retrying <code>requests.Session</code> (exponential backoff, honor <code>Retry-After</code>, timeout on every call). Validate each record with a pydantic <code>Order</code> model; quarantine failures. Buffer to Parquet, then bulk-load via <code>write_pandas</code> into a stage and <b>MERGE on <code>order_id</code></b> so a replay is idempotent. Advance the watermark <b>only after</b> the commit succeeds — otherwise a crash between load and watermark-write silently drops rows. Orchestrate in Airflow with task retries; structured JSON logs carry run_id and row counts.",
    stack: ["Python", "requests", "pydantic", "pyarrow", "Snowflake", "Airflow"]
  },
  {
    topic: "python",
    level: "intermediate",
    title: "Replacing an OOMing pandas job with DuckDB",
    problem: "A nightly pandas aggregation over 60 GB of daily Parquet OOMs on a single 32 GB VM and takes hours when it doesn't crash. You want the smallest change that fixes it without new infrastructure. What do you do?",
    solution: "Drop pandas for the heavy aggregation. Point <b>DuckDB</b> at <code>read_parquet('lake/*.parquet')</code> and express the group-by in SQL — it prunes columns/partitions via pushdown and <b>spills to disk (out-of-core)</b>, so memory stays bounded. <code>COPY</code> the result straight to partitioned Parquet, and hand pandas/Polars only the final small frame. Runtime drops to minutes with no OOM. <ul><li>Why not just add RAM? It doesn't scale and doesn't fix the O(data) memory model of eager pandas.</li><li>If it ever exceeds one machine, the identical SQL lifts into a warehouse — no rewrite.</li></ul>",
    stack: ["Python", "DuckDB", "pyarrow", "Polars"]
  },
  {
    topic: "python",
    level: "intermediate",
    title: "High-fan-out concurrent extraction",
    problem: "Ingest from 800 partner endpoints every 15 minutes; a serial loop overruns the window and one flaky partner currently aborts the entire run. You also must stay under each partner's rate limit. Design the extractor.",
    solution: "Use <b>asyncio + httpx</b> (or a bounded <code>ThreadPoolExecutor</code>) with a <b>semaphore capping concurrency</b> to respect rate limits and not exhaust connections. Each request gets a timeout and a <code>tenacity</code> retry (exponential backoff + jitter) on transient errors. Gather with <b>per-item error isolation</b> (collect via <code>as_completed</code> / <code>return_exceptions=True</code>) so one failing partner is logged and skipped, not fatal. Write each partner's data to an hour-partitioned Parquet path idempotently so a retry overwrites cleanly. Wall time collapses to the slowest handful of calls, not the sum. <ul><li>Gotcha: unbounded concurrency will trip rate limits and open-file limits — always cap it.</li></ul>",
    stack: ["Python", "asyncio", "httpx", "tenacity", "pyarrow"]
  },
  {
    topic: "python",
    level: "intermediate",
    title: "Contract-enforced, tested, packaged ETL",
    problem: "A loose ingestion script has no tests, leaks bad data, and behaves differently in dev vs prod because deps drift. How do you turn it into a trustworthy, deployable artifact?",
    solution: "Refactor into a <b>package</b>: pure transform functions (unit-tested with pytest fixtures/parametrize on tiny frames, external IO mocked with <code>responses</code>/<code>moto</code>), a pydantic contract validating every record at the boundary, and <code>pydantic-settings</code> for env config with secrets from a manager. Manage deps with <b>uv + a committed lockfile</b> so dev/CI/prod get byte-identical deps; expose a CLI via <code>[project.scripts]</code>; build a wheel and bake it into a slim Docker image. Airflow's <code>KubernetesPodOperator</code> runs the same hermetic image everywhere, with a pandera/dbt data-quality gate before load. <ul><li>Assert on schema and row counts in tests, not just values.</li></ul>",
    stack: ["Python", "pydantic", "pytest", "uv", "Docker", "Airflow"]
  },
  {
    topic: "python",
    level: "intermediate",
    title: "pandas vs Polars vs DuckDB for a 30 GB join",
    problem: "You must join a 30 GB fact Parquet to a 200 MB dimension and aggregate, nightly, on a 64 GB single node. pandas is the team's default. Which engine do you pick and how do you justify it over the other two?",
    solution: "Either <b>Polars lazy</b> or <b>DuckDB</b> — both are single-node, multi-threaded, Arrow-backed, and stream/spill so 30 GB on 64 GB is safe; pandas would balloon to ~150–300 GB in memory and OOM. Choose by team ergonomics: <b>DuckDB</b> if the logic is naturally SQL (joins, group-bys, window functions) and you want zero library churn; <b>Polars lazy</b> if you want a DataFrame API with a query optimizer (predicate/projection pushdown, CSE) and Python-side composition. <ul><li>They interop for free via Arrow, so you can do the join in DuckDB and post-process in Polars zero-copy.</li><li>Gotcha: broadcast the small dimension — don't shuffle it; both engines handle this, but verify the plan.</li></ul>",
    stack: ["Python", "Polars", "DuckDB", "pyarrow"]
  },
  {
    topic: "python",
    level: "intermediate",
    title: "Kafka consumer to lake with at-least-once",
    problem: "You consume a Kafka topic in Python and land events as Parquet in S3. The consumer group gives <b>at-least-once</b> delivery, so duplicates are inevitable on rebalance/restart. How do you build the sink so the lake is not polluted with dupes?",
    solution: "Accept that Kafka redelivers and make the <b>sink idempotent</b> rather than chasing exactly-once. Batch messages, write each batch to a temp object, then atomically publish; key the output partition by event time (<code>dt=</code>) and dedupe on a stable event key (<code>event_id</code>) at read/compaction time or via a MERGE if landing in a warehouse. Commit Kafka offsets <b>only after</b> the batch is durably written — commit-then-write risks data loss, write-then-commit risks dupes (the safe side, since the sink dedupes). <ul><li>Include the Kafka partition+offset in each record for lineage and replay.</li><li>Gotcha: don't commit per-message — batch offset commits, and never auto-commit before the write.</li></ul>",
    stack: ["Python", "Kafka", "pyarrow", "S3"]
  },
  {
    topic: "python",
    level: "intermediate",
    title: "Safe, fast warehouse loads from Python",
    problem: "A loader builds SQL with f-strings from incoming values and inserts 10M rows row-by-row into Snowflake; it is slow and a pentest flagged injection risk. Fix both the safety and the performance problem.",
    solution: "Two independent fixes. <b>Safety</b>: never interpolate values into SQL — use parameterized queries (SQLAlchemy <code>text(...)</code> with bind params or the vendor connector's paramstyle) so the driver escapes them. <b>Performance</b>: stop row-by-row INSERTs — stage the data as Parquet/CSV and use Snowflake's bulk path (<code>write_pandas</code> or <code>COPY</code> from a stage), which is orders of magnitude faster. Wrap the load in a transaction (<code>engine.begin()</code>) so it commits or rolls back atomically, and use <code>pool_pre_ping</code> so stale pooled connections in a long job are replaced. <ul><li>Gotcha: a giant single <code>INSERT ... VALUES</code> is not the fix — it still parses/plans row-wise and hits size limits; use the bulk loader.</li></ul>",
    stack: ["Python", "SQLAlchemy", "Snowflake", "pyarrow"]
  },
  {
    topic: "python",
    level: "intermediate",
    title: "Choosing concurrency: parse-heavy vs IO-heavy",
    problem: "One stage downloads 5,000 small files (IO-bound); the next stage decompresses and parses them into records (CPU-bound). A single ThreadPoolExecutor is used for both and the parse stage barely uses the 16 cores. Why, and how do you fix it?",
    solution: "The GIL serializes CPU-bound Python bytecode, so threads help the <b>download</b> (GIL released during IO) but <b>not</b> the parse — all threads contend for one interpreter lock, using effectively one core. Split the models: <b>ThreadPoolExecutor</b> (or asyncio) for the IO-bound downloads, and <b>ProcessPoolExecutor / multiprocessing</b> for the CPU-bound parse so it runs across all cores. <ul><li>Better yet, push heavy parse into a vectorized/Arrow engine (Polars/DuckDB) that releases the GIL and runs native multithreaded code — often faster than multiprocessing and with less serialization overhead.</li><li>Gotcha: multiprocessing pickles inputs/outputs — keep payloads coarse-grained to amortize that cost.</li></ul>",
    stack: ["Python", "concurrent.futures", "Polars"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "python",
    level: "advanced",
    title: "Duplicate + malformed rows: two root causes",
    problem: "Analysts report both duplicate and malformed rows from your pipeline. It only happens on nights when the Airflow task retried. You have one symptom but likely two distinct root causes. Diagnose and fix each.",
    solution: "<b>Cause 1 — non-idempotent writes:</b> the task appended, so the orchestrator's retry wrote the slice twice. Fix by making the write idempotent — overwrite the run's partition (delete-then-write) or MERGE on a business key, with an atomic write-then-rename so a partial write is never visible. <b>Cause 2 — no validation:</b> malformed rows slipped through with no contract. Add a pydantic/pandera gate at ingest that rejects or quarantines bad rows and fails the run on a contract breach. <ul><li>Add pytest coverage for the transform and a dbt-test / Great Expectations gate before load so regressions are caught pre-load.</li><li>Key insight: 'task ran twice' must be decoupled from 'data duplicated' — idempotency is what decouples them.</li></ul>",
    stack: ["Python", "pydantic", "Airflow", "dbt"]
  },
  {
    topic: "python",
    level: "advanced",
    title: "Watermark race drops rows on crash",
    problem: "An incremental job reads a max-<code>updated_at</code> watermark, loads new rows, then writes the new watermark. Occasionally rows are silently missing after a crash. Two subtleties are biting you: ordering and boundary equality. Find them and fix the design.",
    solution: "Two bugs. <b>Ordering:</b> if the watermark is advanced <i>before</i> the load commits (or in a separate non-atomic step), a crash in between skips the un-loaded slice forever — always advance the watermark only after a durable, idempotent commit. <b>Boundary:</b> a strict <code>updated_at &gt; wm</code> with second-granularity timestamps drops rows sharing the exact boundary second that arrived after the read; use <code>&gt;=</code> with an idempotent MERGE (so re-reading the boundary is harmless) or a monotonic id, and account for late/out-of-order data with a lookback window. <ul><li>Also beware source clock skew and transactions committing out of <code>updated_at</code> order — a small overlap window plus dedupe on key is the robust pattern.</li></ul>",
    stack: ["Python", "SQLAlchemy", "Snowflake", "Airflow"]
  },
  {
    topic: "python",
    level: "advanced",
    title: "Spark job slower than DuckDB on one node",
    problem: "A team ran a 40 GB aggregation on a 10-node Spark cluster to 'be safe'; it's slower and costs 20x more than a DuckDB one-liner on a single fat VM. When does distributed actually win, and what were they paying for?",
    solution: "For 40 GB that fits on one machine, Spark is almost always the wrong choice: you pay <b>JVM startup, cluster scheduling, network shuffle, and serialization</b> overhead that single-node DuckDB/Polars avoid entirely by running native, cache-friendly, multithreaded code in-process. Distributed only wins when data <b>truly exceeds one large machine</b> (100s of GB–PB), or you need cluster-wide parallel shuffle/joins beyond one node's memory+disk, or you're already sitting in a Spark/Databricks platform for other reasons. <ul><li>Rule: size the data first; reach for Spark by exception, not default.</li><li>Gotcha: 'to be safe' scaling out often makes jobs slower and far costlier — measure before distributing.</li></ul>",
    stack: ["Python", "Spark", "DuckDB", "Databricks"]
  },
  {
    topic: "python",
    level: "advanced",
    title: "Bounded, resilient 500-endpoint ingestion",
    problem: "You must ingest 500 REST endpoints hourly within a 10-minute window. A serial loop takes 40 minutes. Naive parallelism trips rate limits (429 storms), leaks connections, and one slow endpoint tail-latencies the whole batch. Design it to be fast <i>and</i> safe.",
    solution: "Parallelize the IO with <b>asyncio + httpx</b> (or a 16–32 worker ThreadPoolExecutor), bounded by a <b>semaphore</b> sized to each host's rate limit, reusing a single pooled client to avoid connection leaks. Give every call a timeout and a retry-with-backoff+jitter on 429/5xx that honors <code>Retry-After</code>. Isolate per-endpoint failures (<code>as_completed</code>) so one bad endpoint is logged and skipped, not fatal, and set an overall deadline so a stuck tail doesn't blow the window. Write results idempotently (hour partition) so a partial retry is safe. <ul><li>Wall time becomes the slowest few calls, not the sum.</li><li>Gotcha: per-host vs global concurrency differ — throttle per host or you'll still 429 a single hot API.</li></ul>",
    stack: ["Python", "asyncio", "httpx", "tenacity", "Airflow"]
  },
  {
    topic: "python",
    level: "advanced",
    title: "Skewed group-by melts one worker",
    problem: "A Polars/Spark aggregation grouping events by <code>customer_id</code> runs fine in dev but in prod one worker runs 30x longer and OOMs. Profiling shows 90% of rows belong to 5 mega-customers. What's happening and how do you fix it?",
    solution: "Classic <b>data skew</b>: hashing on <code>customer_id</code> sends all rows for a hot key to one partition/worker, which becomes a straggler and can OOM while others idle. Fixes: <ul><li><b>Salt</b> the hot keys — add a random suffix to split a mega-key across N partitions, aggregate partially, then re-aggregate the N partials (two-stage aggregation).</li><li>Use a <b>pre-aggregation / combiner</b> so each partition reduces locally before the shuffle, shrinking what the hot partition receives.</li><li>Isolate known mega-customers into a separate path, or increase partitions for the skewed stage.</li></ul>On a single node (DuckDB/Polars) skew shows as memory pressure on one group — streaming/out-of-core execution plus partial aggregation is the equivalent fix. Gotcha: just adding workers doesn't help — the hot key still lands on one.",
    stack: ["Python", "Polars", "Spark"]
  },
  {
    topic: "python",
    level: "advanced",
    title: "Memory-flat pipeline: the hidden materialization",
    problem: "A pipeline is 'streaming' via generators end to end, yet still OOMs on large inputs. It reads a generator, but a <code>sorted()</code> and a <code>pd.DataFrame(list(gen))</code> sit in the middle. Why does laziness break, and how do you keep it truly O(1)?",
    solution: "Any operation that must see all data at once — <code>list()</code>, <code>sorted()</code>, a full <code>DataFrame(...)</code>, a global de-dup <code>set</code> that grows unbounded, or a non-streaming group-by — <b>materializes</b> the stream and destroys the constant-memory property no matter how lazy the surrounding code is. Fixes: replace in-memory <code>sorted()</code> with an <b>external merge sort</b> or push the sort/group-by into an engine that spills (DuckDB, Polars <code>sink_parquet</code> with <code>collect(streaming=True)</code>); write output in <b>batches</b> so nothing accumulates; bound any dedup state (e.g. sort-based or a Bloom filter) instead of an unbounded set. <ul><li>Rule: a pipeline is only as memory-flat as its greediest stage — audit for the one operator that pulls everything.</li></ul>",
    stack: ["Python", "Polars", "DuckDB", "itertools"]
  }
);
