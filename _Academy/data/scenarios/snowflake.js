window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "snowflake",
    level: "beginner",
    title: "Right-sizing a warehouse for a nightly batch",
    problem: "Your nightly dbt run currently uses an X-SMALL warehouse and takes 3 hours, with the Query Profile showing heavy <b>spilling to local and remote storage</b> on the big fact-table transforms. Finance is fine with the run finishing faster; they just don't want idle cost. Do you scale up, scale out, or leave it — and what's the cost implication?",
    solution: "Spilling means the query ran out of memory on the current size, so this is a <b>scale-UP</b> problem, not scale-out. Move to MEDIUM/LARGE and re-check the profile until spilling disappears. Counter-intuitively this is often <b>cost-neutral or cheaper</b>: a LARGE (8 credits/hr) that finishes in 30 min costs 4 credit-hours vs an XS (1 credit/hr) grinding 3 hours = 3 credit-hours, but the LARGE avoids remote-spill re-reads and frees the schedule. <ul><li>Scale <b>out</b> (multi-cluster) is for concurrency, not a single slow batch.</li><li>Keep <code>AUTO_SUSPEND=60</code> so there's zero idle cost between runs.</li></ul>",
    stack: ["Snowflake", "dbt"]
  },
  {
    topic: "snowflake",
    level: "beginner",
    title: "Auto-suspend that's too aggressive",
    problem: "To save money someone set <code>AUTO_SUSPEND = 1</code> (second) on the BI warehouse. Dashboards now feel <i>slower</i> than before, even though the warehouse is the same size and the queries are identical. Why, and what value should you actually use?",
    solution: "Suspending discards the <b>warehouse-local SSD cache</b> of raw micro-partitions. With a 1-second suspend, the warehouse cold-starts on almost every query and must re-read partitions from object storage instead of warm SSD. Set <code>AUTO_SUSPEND</code> to something like <b>60–300 seconds</b> for interactive BI so the cache survives short gaps between user clicks, while still suspending during real idle periods. The result cache (24h, Cloud Services) still helps for identical queries, but distinct dashboard filters miss it and pay the cold-read tax.",
    stack: ["Snowflake"]
  },
  {
    topic: "snowflake",
    level: "beginner",
    title: "A COUNT(*) that returns instantly",
    problem: "An analyst runs <code>SELECT COUNT(*) FROM events</code> on a 4 TB table and it returns in under a second without a running warehouse even being warm — but <code>SELECT COUNT(*) FROM events WHERE status = 'paid'</code> takes 20 seconds. Explain the difference and what it teaches about Snowflake.",
    solution: "Bare <code>COUNT(*)</code>, <code>MIN</code>, and <code>MAX</code> on a whole table are answered from the <b>metadata cache</b> (per-micro-partition row counts and min/max) in the Cloud Services layer — <b>no warehouse scan, no credits</b>. The moment you add a <code>WHERE status='paid'</code> predicate on a non-metadata-resolvable column, Snowflake must actually scan qualifying micro-partitions on a warehouse. Lesson: metadata answers structural questions for free; anything requiring row inspection needs compute. Pruning (via min/max) then decides how <i>many</i> partitions get scanned.",
    stack: ["Snowflake"]
  },
  {
    topic: "snowflake",
    level: "beginner",
    title: "Loading a daily S3 file drop",
    problem: "A partner drops one large CSV into an S3 bucket once a day at 2 AM. You need it in Snowflake shortly after. Do you use <code>COPY INTO</code>, Snowpipe, or Snowpipe Streaming — and why not the others?",
    solution: "One predictable large file per day is a textbook <b>bulk <code>COPY INTO</code></b> on a small user warehouse, ideally triggered by Airflow after the drop lands. Snowpipe (serverless, event-notification-driven micro-batches) shines when files arrive <b>continuously and unpredictably</b> — overkill and slightly costlier per-file here. Snowpipe Streaming is for <b>row-level</b> sub-minute ingestion from an SDK/Kafka connector, which this batch file isn't. Point the COPY at a stage over the bucket with a defined <code>FILE_FORMAT</code>, and let the load metadata skip already-loaded files idempotently.",
    stack: ["Snowflake", "S3", "Airflow"]
  },
  {
    topic: "snowflake",
    level: "beginner",
    title: "Reading one field out of a JSON blob",
    problem: "Raw webhook payloads land in a single <b>VARIANT</b> column <code>raw</code>. A dashboard only needs <code>raw.customer.tier</code> as a string and <code>raw.amount</code> as a number. Write the access and explain why you shouldn't just store everything as VARCHAR.",
    solution: "Access nested fields with path + cast: <code>raw:customer.tier::STRING</code> and <code>raw:amount::NUMBER</code>. Storing the payload as VARIANT (not VARCHAR) lets Snowflake <b>shred it into columnar sub-columns</b>, so filtering/pruning on <code>raw:customer.tier</code> still works and schema evolution is free — new keys just appear. A raw VARCHAR blob would force full-string parsing on every query with no pruning. For a hot dashboard, project the two fields into typed columns (via a view or dynamic table) so BI never re-parses.",
    stack: ["Snowflake"]
  },
  {
    topic: "snowflake",
    level: "beginner",
    title: "Granting an analyst read access the right way",
    problem: "A new analyst can log in but every query fails with 'insufficient privileges,' even after you ran <code>GRANT SELECT ON ALL TABLES ... TO USER jdoe</code>. What's wrong and what's the correct grant chain?",
    solution: "Two mistakes. First, you <b>never grant privileges directly to users</b> in Snowflake — grant to a <b>role</b>, then the role to the user. Second, <code>SELECT</code> on tables isn't enough: the role needs <code>USAGE</code> on the <b>warehouse, database, and schema</b> before it can touch tables. Correct chain: create an <code>analyst</code> role, grant USAGE on wh+db+schema, SELECT on ALL and <b>FUTURE</b> tables (so new tables are auto-covered), then <code>GRANT ROLE analyst TO USER jdoe</code>. FUTURE grants prevent the classic 'new table nobody can see' ticket.",
    stack: ["Snowflake"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "snowflake",
    level: "intermediate",
    title: "Near-real-time CDC: Kafka → Snowpipe Streaming → Streams/Tasks → dbt",
    problem: "Order events flow through Kafka at ~5k msg/s; the business wants dashboards no more than a couple minutes stale, with clean dimensional marts — not raw JSON. Design the pipeline and justify each hop.",
    solution: "Use the <b>Snowflake Kafka connector in Snowpipe Streaming mode</b> to write rows straight into <code>raw_orders</code> with second-level latency and no staged files (avoids the file-batching latency of classic Snowpipe). Put a <b>Stream</b> on <code>raw_orders</code> to capture new rows, and a <b>Task</b> (<code>SCHEDULE '1 MINUTE'</code>, gated on <code>SYSTEM$STREAM_HAS_DATA</code> so it costs nothing when idle) that MERGEs deltas into cleansed staging. <b>dbt</b> (running in-warehouse, orchestrated by Airflow) builds the star schema incrementally. BI reads a dedicated multi-cluster BI_WH so dashboards never contend with the pipeline. The stream gate is what keeps this cheap between bursts.",
    stack: ["Kafka", "Snowpipe Streaming", "Streams & Tasks", "dbt", "Airflow"]
  },
  {
    topic: "snowflake",
    level: "intermediate",
    title: "Instant, safe dev/test environments from production",
    problem: "Engineers need realistic full-scale data to test a schema migration, but copying the 8 TB prod database is slow and would double storage cost. You also need each engineer isolated so their destructive tests don't collide. What do you build?",
    solution: "<b>Zero-copy clone</b> the whole prod DB: <code>CREATE DATABASE dev_alice CLONE prod</code> — instant, metadata-only, <b>no extra storage</b> until modified (copy-on-write). Each engineer gets a private full-scale sandbox, runs the migration destructively, then drops it. In CI, clone per branch, run <code>dbt build</code> + tests against real-shaped data, and tear down at job end. Combine with Time Travel to clone <i>yesterday's exact state</i> to reproduce a bug. Gotcha: clones only cost storage for the <b>diverged</b> partitions, so long-lived heavily-mutated clones do accumulate cost — keep them short-lived.",
    stack: ["Snowflake", "dbt", "GitHub Actions"]
  },
  {
    topic: "snowflake",
    level: "intermediate",
    title: "Semi-structured event analytics at scale",
    problem: "Product emits nested JSON with a schema that changes weekly. Analysts want SQL over it without a rigid upfront schema and without standing up a NoSQL store, but a naive <code>FLATTEN</code>-everything view is scanning the full table every time. How do you make it fast and future-proof?",
    solution: "Land raw JSON into a <b>VARIANT</b> column via Snowpipe auto-ingest; Snowflake shreds it into columnar sub-columns so pruning still works. Don't force analysts to <code>LATERAL FLATTEN</code> the whole payload on every query — instead run a <b>dynamic table</b> (or scheduled Task) that projects the hot fields (<code>raw:user.id::INT</code>, exploded <code>raw:items</code>) into typed columns refreshed on a target lag. BI reads the typed table (fast, prunable); ad-hoc analysts still reach into VARIANT for cold fields. Schema evolution stays free — new keys appear in VARIANT and you promote them when they matter.",
    stack: ["Snowpipe", "Dynamic Tables", "Tableau"]
  },
  {
    topic: "snowflake",
    level: "intermediate",
    title: "In-warehouse ML feature engineering with Snowpark",
    problem: "A data science team wants to build features from 3 TB of warehouse data. Their current workflow exports Parquet to S3, spins up a Spark cluster, and writes features back — slow, and it copies governed data outside Snowflake's RBAC. Propose an alternative and name the tradeoff.",
    solution: "Use <b>Snowpark for Python</b>: DataFrame transformations are lazily compiled to SQL and <b>pushed down</b> to a warehouse, so data never leaves the platform and stays under one RBAC/governance model. Register Python <b>UDFs/UDTFs</b> and stored procedures for custom logic; use <b>Snowpark-optimized</b> (memory-heavy) warehouses for training. Persist features to tables the model reads directly. Tradeoff: you trade Spark's arbitrary-Python flexibility and ecosystem for pushdown performance, zero data movement, and governance — usually a win, but heavy iterative Python that <i>can't</i> be expressed as pushdown may still spill to a UDF and lose the advantage.",
    stack: ["Snowpark", "S3", "Snowflake"]
  },
  {
    topic: "snowflake",
    level: "intermediate",
    title: "Choosing a clustering key for a fact table",
    problem: "A 6 TB <code>fact_events</code> table is loaded continuously from Kafka. The two dominant query patterns are (a) BI filtering by <code>event_date</code> range + <code>region</code>, and (b) support looking up a single <code>event_id</code> (a UUID). Analysts want you to <code>CLUSTER BY (event_id)</code> 'because it's unique.' What do you actually do?",
    solution: "Do <b>not</b> cluster by the UUID — a clustering key should be <b>low-to-moderate cardinality</b> and used in <i>range/filter</i> predicates, not a unique point-lookup column, which auto-clustering would churn expensively without helping pruning. Cluster by <code>(event_date, region)</code> to serve pattern (a). For pattern (b)'s selective high-cardinality point lookups, add the <b>Search Optimization Service</b> (<code>ALTER TABLE fact_events ADD SEARCH OPTIMIZATION</code>). Verify with <code>SYSTEM$CLUSTERING_INFORMATION</code> that depth/overlap are low. This splits the two access patterns onto the two features designed for them.",
    stack: ["Snowflake", "Kafka"]
  },
  {
    topic: "snowflake",
    level: "intermediate",
    title: "Isolating ETL from BI without duplicating data",
    problem: "At 8 AM the Airflow-triggered ETL and the exec dashboard both hammer Snowflake and everything crawls. A junior suggests replicating the tables into a second database so BI reads a copy. Is that necessary? What's the right design?",
    solution: "No copy needed — Snowflake's <b>shared storage</b> means multiple warehouses read the <i>same</i> micro-partitions with zero contention. The problem is they share one <b>warehouse</b>. Split compute: an <code>ETL_WH</code> (larger, scale-<b>up</b> for the heavy transform load) and a <code>BI_WH</code> (<b>multi-cluster</b>, scale-out for concurrent dashboard users). Both query the same tables. Set sane <code>AUTO_SUSPEND</code> on ETL and <code>MIN_CLUSTER_COUNT=1 / MAX=N</code> on BI so it scales out only at peak. Duplicating data would add storage cost, staleness, and a sync pipeline for nothing.",
    stack: ["Snowflake", "Airflow"]
  },
  {
    topic: "snowflake",
    level: "intermediate",
    title: "Live data share to a partner instead of nightly S3 exports",
    problem: "A partner currently receives a nightly S3 file export of one curated table via an Airflow job. It's brittle (failed loads, stale data, PII-in-flight risk) and they complain the data is a day old. Give them live access without the file pipeline. What are the guardrails?",
    solution: "Use <b>Secure Data Sharing</b>: create a <code>SHARE</code>, grant USAGE on the DB/schema and SELECT on a <b>secure view</b> (never the base table) that filters columns/rows to exactly what the partner may see, then <code>ALTER SHARE ... ADD ACCOUNTS = partner_acct</code>. They mount a read-only database, always see <b>live</b> data, and pay only their own compute — no copy, no export job, no PII sitting in S3. Guardrails: expose a <i>secure</i> view (hides the query and underlying columns), and for cross-region/cross-cloud partners set up replication since sharing is same-region by default. Kill the Airflow export.",
    stack: ["Snowflake", "S3", "Airflow"]
  },
  {
    topic: "snowflake",
    level: "intermediate",
    title: "Backfilling a dbt incremental model after a bug",
    problem: "A bug in a dbt incremental model corrupted the last 10 days of a marts table. You have Enterprise (up-to-90-day Time Travel). You need to restore the good state and re-run the fixed model with minimal downtime and no full rebuild of the 2 TB base. Approach?",
    solution: "First, snapshot the current (corrupted) table to a clone in case you need forensics: <code>CREATE TABLE marts_bad CLONE marts</code>. Then restore the marts table to just before the bad run using Time Travel: <code>CREATE OR REPLACE TABLE marts CLONE marts BEFORE(STATEMENT => '<first_bad_query_id>')</code> — instant, metadata-only. Fix the dbt model, then run it with <code>--full-refresh</code> scoped to the affected 10-day partition (or a <code>where</code> incremental predicate) rather than rebuilding 2 TB. Because the base tables are untouched, dbt only recomputes the corrupted window. Verify row counts before swapping into production reads.",
    stack: ["Snowflake", "dbt"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "snowflake",
    level: "advanced",
    title: "A clustered table that still scans every partition",
    problem: "A 20 TB table is <code>CLUSTER BY (event_date)</code>, yet a dashboard query <code>WHERE DATE_TRUNC('day', event_ts) = '2026-07-01'</code> scans ~100% of partitions and costs a fortune. Auto-clustering credits are also climbing. Diagnose the root cause and fix it.",
    solution: "Two independent problems. <ul><li><b>Pruning is defeated by the function on the column</b>: <code>DATE_TRUNC('day', event_ts)</code> means the predicate isn't a direct min/max comparison on the clustering key, so the optimizer can't skip partitions. Rewrite as a range on the raw column: <code>WHERE event_ts >= '2026-07-01' AND event_ts < '2026-07-02'</code>. The clustering column and the filter column must match.</li><li><b>Rising auto-clustering cost</b>: continuous loads that arrive roughly in <code>event_date</code> order shouldn't churn much — check <code>SYSTEM$CLUSTERING_INFORMATION</code> for high overlap/depth. If late-arriving events constantly reorder old partitions, the reclustering never settles. Consider clustering on the <i>load-correlated</i> column instead, or widen the key.</li></ul>Confirm the fix in Query Profile: partitions-scanned should drop sharply.",
    stack: ["Snowflake"]
  },
  {
    topic: "snowflake",
    level: "advanced",
    title: "Streams+Tasks pipeline silently dropping changes",
    problem: "A Stream→Task MERGE pipeline works, but occasionally rows that were updated in the source never make it to the target, and no error is logged. The Task runs every minute gated on <code>SYSTEM$STREAM_HAS_DATA</code>. Two engineers query the same stream in different tasks. What's the failure mode and how do you make it correct?",
    solution: "A <b>Stream is consumed on read within a DML transaction</b> — the first Task that successfully MERGEs from the stream <b>advances its offset</b>, so a second consumer sees an empty stream and the deltas are gone. Two tasks on <i>one</i> stream is the bug: they race and each swallows part of the change set. Fixes: <ul><li>Give each independent consumer its <b>own stream</b> on the table — offsets are per-stream.</li><li>Ensure the MERGE and any dependent reads are in the <b>same transaction</b> as the stream consumption; a partial/committed read still advances the offset.</li><li>Watch <b>stream staleness</b>: if the stream isn't consumed within the table's Time Travel retention it goes stale and can miss data — monitor <code>SYSTEM$STREAM_HAS_DATA</code> lag and the stale-after timestamp.</li></ul>",
    stack: ["Snowflake", "Kafka"]
  },
  {
    topic: "snowflake",
    level: "advanced",
    title: "Snowpipe latency and cost blow-up under a file storm",
    problem: "An upstream Kafka-to-S3 sink writes thousands of tiny (~5 KB) files per minute, each triggering Snowpipe via event notifications. Load latency has crept from seconds to minutes and the serverless Snowpipe bill tripled. Root-cause it and redesign.",
    solution: "Snowpipe has <b>per-file overhead</b> — thousands of tiny files means the queue backs up (latency) and you pay a per-file processing floor (cost). The upstream sink is producing pathological file sizes. Fixes, in order of preference: <ul><li>Reconfigure the S3 sink to <b>roll larger files</b> (target 100–250 MB, or time/size-based flush) so each Snowpipe notification does real work — the single biggest lever.</li><li>Better: switch to <b>Snowpipe Streaming</b> via the Kafka connector, which ingests rows directly with no staged files at all, eliminating the file-count problem and lowering latency to seconds.</li></ul>Tiny-file storms are the classic Snowpipe anti-pattern; the ingestion method and the file-sizing upstream must be co-designed with the latency SLA.",
    stack: ["Snowpipe", "Kafka", "S3"]
  },
  {
    topic: "snowflake",
    level: "advanced",
    title: "The mystery credit spike: debugging cost to root cause",
    problem: "Month-end Snowflake spend jumped 40% with no new workloads announced. Warehouse compute looks flat in the UI. You're handed the bill and told 'find it.' Walk through how you isolate the cause using account metadata.",
    solution: "Compute isn't the whole picture — attack it systematically with <code>SNOWFLAKE.ACCOUNT_USAGE</code>: <ul><li><b>Compute</b>: <code>WAREHOUSE_METERING_HISTORY</code> by warehouse — look for a warehouse whose <code>AUTO_SUSPEND</code> got disabled or bumped to hours (idle burn), or a size that was ALTERed up.</li><li><b>Serverless</b>: query <code>AUTOMATIC_CLUSTERING_HISTORY</code>, <code>PIPE_USAGE_HISTORY</code>, <code>SERVERLESS_TASK_HISTORY</code>, <code>MATERIALIZED_VIEW_REFRESH_HISTORY</code>, <code>SEARCH_OPTIMIZATION_HISTORY</code> — a new clustering key on a churny table or a tiny-file Snowpipe storm hides here, invisible in warehouse compute.</li><li><b>Storage</b>: <code>TABLE_STORAGE_METRICS</code> for Time-Travel/Fail-safe growth from a table with a long retention that got heavily rewritten, or abandoned long-lived clones that diverged.</li><li><b>Query-level</b>: <code>QUERY_HISTORY</code> ranked by credits for a runaway repeated query.</li></ul>The usual culprit is a <b>serverless</b> feature (auto-clustering / Snowpipe) or a <b>disabled auto-suspend</b>, not visible in the headline compute chart.",
    stack: ["Snowflake"]
  },
  {
    topic: "snowflake",
    level: "advanced",
    title: "Multi-cluster warehouse: queuing vs credit efficiency",
    problem: "A BI_WH is MEDIUM, <code>MIN_CLUSTER_COUNT=1, MAX=10, SCALING_POLICY='STANDARD'</code>. During the 9 AM peak users see query <b>queuing</b>, yet finance complains the warehouse spun up 8 clusters and burned credits. Individual queries aren't slow once they run. Tune this — what levers, and what's the STANDARD vs ECONOMY tradeoff?",
    solution: "Queuing with fast-once-running queries is a <b>concurrency</b> (scale-out) signal, not a size (scale-up) one — so keeping MEDIUM is right; the question is cluster behavior. <ul><li><code>SCALING_POLICY='STANDARD'</code> favors <b>performance</b>: it spins up a new cluster aggressively on the first sign of queuing (minimizes wait, spends more). <code>'ECONOMY'</code> waits until there's enough queued load to keep a fresh cluster busy ~6 minutes before starting one — fewer credits, more queuing.</li><li>If the 8-cluster burst is genuinely peak demand, that's working as designed; cap <code>MAX_CLUSTER_COUNT</code> to your budget ceiling and accept some queuing beyond it.</li><li>If bursts are short and spiky, switch to <b>ECONOMY</b> to stop thrashing clusters up/down. Also consider raising <code>MIN_CLUSTER_COUNT</code> to 2 only if the first-minute queue is the pain.</li></ul>The real tradeoff is <b>latency vs credits</b>: STANDARD buys responsiveness, ECONOMY buys efficiency.",
    stack: ["Snowflake"]
  },
  {
    topic: "snowflake",
    level: "advanced",
    title: "Reproducing a corrupted result across Time Travel, clones, and dbt",
    problem: "A stakeholder says a KPI was wrong 'last Tuesday' but is right now. The dbt models, the source tables, and a Fivetran connector schema all changed since. You must reproduce Tuesday's exact number to confirm the bug and its blast radius — without disturbing prod. How?",
    solution: "Rebuild Tuesday's world from immutable history. <ul><li><b>Clone the source tables as of Tuesday</b>: <code>CREATE DATABASE audit CLONE prod AT(TIMESTAMP => 'last Tuesday 09:00'::TIMESTAMP)</code> — instant, zero-copy, gives you the exact micro-partition versions the metadata pointers referenced then. This works because table versions are just pointers over immutable partitions.</li><li><b>Check out the dbt code at Tuesday's git SHA</b> and run it against the cloned source, since the transform logic also changed — a data-only clone won't reproduce a <i>logic</i> bug.</li><li>Compare the recomputed KPI to what was reported; the diff tells you whether the root cause was source data, transform logic, or a Fivetran schema drift.</li></ul>Constraint: Time Travel only reaches back within retention (up to 90 days Enterprise) — if Tuesday is older than the source table's retention window, the clone-from-past fails and you're limited to whatever downstream snapshots or dbt snapshots exist. Fail-safe won't help here (support-only, non-queryable).",
    stack: ["Snowflake", "dbt", "Airflow"]
  }
);
