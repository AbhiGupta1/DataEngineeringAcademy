window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "deltalake",
    level: "beginner",
    title: "Recover a table clobbered by a bad backfill",
    problem: "A backfill job ran 20 minutes ago and overwrote your Gold <code>revenue</code> table with wrong numbers. Dashboards are now showing garbage and stakeholders are asking questions. The wrong write committed cleanly — there's no error to chase. How do you get the correct data back, fast, and prove it's correct before you flip it live?",
    solution: "Use <b>time travel</b>, not a restore-from-backup scramble. Run <code>DESCRIBE HISTORY revenue</code> to see every version with its operation and timestamp, and identify the last good version before the backfill. <b>Verify first</b> with a read-only sanity query: <code>SELECT sum(amt) FROM revenue VERSION AS OF 88</code> — confirm the total matches expectations. Then <code>RESTORE TABLE revenue TO VERSION AS OF 88</code>, which is atomic and near-instant because the old Parquet files still physically exist. <b>Gotcha:</b> this only works while <code>VACUUM</code> hasn't purged those files — if retention is short and vacuum already ran, the old files are gone and you're back to backups.",
    stack: ["Delta Lake", "Databricks SQL"]
  },
  {
    topic: "deltalake",
    level: "beginner",
    title: "Upsert daily user profiles without duplicates",
    problem: "Each day you receive a full-ish snapshot of changed user profiles (new users + edits) as a DataFrame. Appending it duplicates users who changed; overwriting the whole table loses users not in today's file. You need the <code>users</code> table to end up with exactly one current row per user. What operation do you reach for and why not append or overwrite?",
    solution: "Use <code>MERGE INTO</code> — the canonical Delta upsert. Match the target table to the incoming source on the user id: <code>WHEN MATCHED THEN UPDATE SET *</code> and <code>WHEN NOT MATCHED THEN INSERT *</code>. This applies inserts and updates in <b>one atomic transaction</b>, so a reader never sees a half-applied batch. <b>Append</b> is wrong because it creates a second row for every changed user; <b>overwrite</b> is wrong because your source is only the changed subset, so untouched users would vanish. Delta rewrites only the Parquet files that actually contain matched rows (copy-on-write), so cost scales with churn, not table size.",
    stack: ["Delta Lake", "Spark"]
  },
  {
    topic: "deltalake",
    level: "beginner",
    title: "Fix a streaming table drowning in tiny files",
    problem: "A Structured Streaming job writing every 10 seconds has produced ~50,000 tiny Parquet files in one Delta table over a week. Dashboard queries that used to take 2 seconds now take 40. Nothing is broken — the data is correct — but reads crawl. What's the root cause and what do you run?",
    solution: "The symptom is the classic <b>small-files problem</b>: each query pays per-file open + metadata overhead, and 50k files means 50k of those. Run <code>OPTIMIZE metrics WHERE day >= '2026-06-27'</code> to <b>bin-compact</b> the small files into ~1 GB files, scoping the WHERE to recent partitions so you don't rewrite the whole history. If queries filter on a specific high-cardinality column, add <code>ZORDER BY (device_id)</code> to also improve data skipping. Afterward, <code>VACUUM</code> to reclaim the compacted-away files. <b>Prevention:</b> enable <code>optimizeWrite</code>/auto-compaction on the writer or move to liquid clustering so this doesn't recur.",
    stack: ["Delta Lake", "Spark Structured Streaming"]
  },
  {
    topic: "deltalake",
    level: "beginner",
    title: "Pin a reproducible ML training set",
    problem: "A data scientist trains a model on the <code>features</code> table, which is continuously updated by hourly jobs. Six months from now, a reviewer must regenerate byte-identical training data to reproduce the model. If they just re-run <code>SELECT * FROM features</code> later, they'll get different data. How does Delta make this reproducible?",
    solution: "Pin the training read to a specific <b>Delta version</b> and record that version number as model metadata: <code>spark.read.format('delta').option('versionAsOf', 137).table('features')</code>. Time travel guarantees anyone can re-read exactly version 137 and get identical rows, because that version is an immutable set of Parquet files. Log <code>137</code> alongside the model artifact. <b>Critical gotcha:</b> reproducibility is only as durable as your retention window — if <code>VACUUM</code> purges the files behind version 137, the pin breaks. For long-lived reproducibility, set a long retention (or clone the version to a frozen table) so those files survive the audit period.",
    stack: ["Delta Lake", "Spark", "MLflow"]
  },
  {
    topic: "deltalake",
    level: "beginner",
    title: "Stop a bad file from corrupting your table schema",
    problem: "An upstream team occasionally ships a CSV where a numeric <code>amount</code> column arrives as a string, or with an extra unexpected column. On your old raw-Parquet directory this silently corrupted downstream reads for days before anyone noticed. You're migrating to Delta — what protection do you get by default, and how do you allow legitimate new columns?",
    solution: "Delta enforces <b>schema-on-write</b>: a write whose column types don't match the table (string into a numeric column) is <b>rejected at commit time</b>, so bad data never lands — you get a loud failure instead of silent corruption. That's the default and you want it. For <b>legitimate</b> schema growth (a genuinely new column), opt in explicitly per-write with <code>.option('mergeSchema','true')</code>, which adds the new column while preserving existing rows. Use <code>overwriteSchema</code> only when deliberately replacing the schema. The point: mismatches fail closed by default, and evolution is a conscious, per-write decision — never an accident.",
    stack: ["Delta Lake", "Spark"]
  },
  {
    topic: "deltalake",
    level: "beginner",
    title: "Audit what changed in a table last night",
    problem: "A stakeholder asks: 'Who or what modified the <code>orders</code> table between last night and now, and can you show me the numbers as they were at 6pm yesterday?' You have no separate audit system. Can Delta answer this without extra tooling?",
    solution: "Yes — the transaction log <i>is</i> the audit trail. Run <code>DESCRIBE HISTORY orders</code> to list every commit with its <b>version, timestamp, operation</b> (MERGE/WRITE/DELETE), operation parameters, and metrics like rows updated. To see the table as it was at 6pm, use timestamp-based time travel: <code>SELECT * FROM orders TIMESTAMP AS OF '2026-07-03 18:00:00'</code>. Together these answer both 'what happened' and 'what did it look like then' from the log alone. <b>Gotcha:</b> history is bounded by log retention (<code>delta.logRetentionDuration</code>, 30 days default) and file availability by VACUUM — so very old audits may need a longer retention policy set in advance.",
    stack: ["Delta Lake"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "deltalake",
    level: "intermediate",
    title: "Kafka → Delta medallion lakehouse, exactly-once",
    problem: "Raw clickstream arrives on Kafka at 80k events/sec. You need reliable, deduplicated tables for BI and ML without standing up a separate warehouse, and pipelines must be <b>restartable exactly-once</b> after a crash — no duplicated or lost events. Design the layers and explain where exactly-once actually comes from.",
    solution: "Build a <b>medallion</b> pipeline. Stream Kafka into a <b>Bronze</b> Delta table: append raw, schema-enforced, one row per event. A second Structured Streaming job reads Bronze <i>as a Delta source</i>, applies a watermark + <code>dropDuplicates(['event_id'])</code>, and writes <b>Silver</b>. Exactly-once comes from two things working together: Delta commits are atomic, and the stream's <b>checkpoint</b> records Kafka offsets / Delta source versions transactionally with the sink write — so a replay after crash re-processes from the last committed offset without double-writing. <b>Gold</b> aggregates consume Silver's <b>Change Data Feed</b> incrementally. Schedule <code>OPTIMIZE ZORDER</code> and <code>VACUUM</code>. The same open Parquet is readable by Trino/DuckDB, so no warehouse copy.",
    stack: ["Kafka", "Spark Structured Streaming", "Delta Lake", "Trino"]
  },
  {
    topic: "deltalake",
    level: "intermediate",
    title: "dbt + Airflow batch lakehouse on Delta",
    problem: "The analytics team wants dbt-style SQL transforms with tests and lineage, but on lake economics with time travel and safe schema changes — not a pricey always-on warehouse. They also need a failed deploy to be trivially reversible. How do you wire dbt, Airflow, and Delta together?",
    solution: "Airflow orchestrates a daily DAG. Ingestion tasks land source extracts into <b>Bronze</b> Delta. <b>dbt</b> (Spark/Databricks adapter) materializes Silver and Gold Delta models, running <code>not_null</code>/<code>unique</code> tests <i>before</i> publishing downstream. Schema drift from upstream is absorbed with <code>mergeSchema</code> so new columns don't break the run. The key win: <b>every dbt run creates a new Delta version</b>, so a bad deploy is undone atomically with <code>RESTORE</code>, and analysts audit exactly what changed via <code>DESCRIBE HISTORY</code>. <b>Tradeoff:</b> batch dbt gives simplicity and testability but not sub-minute freshness — if you need streaming, that's a separate Structured Streaming path, not dbt. VACUUM runs weekly.",
    stack: ["Airflow", "dbt", "Spark", "Delta Lake"]
  },
  {
    topic: "deltalake",
    level: "intermediate",
    title: "Apply a Debezium CDC stream to a Silver dimension",
    problem: "Debezium publishes row-level changes (insert/update/delete, each with an <code>op</code> flag) from a Postgres <code>customers</code> table onto Kafka. You must keep a Silver Delta dimension continuously in sync. A naive append accumulates every historical change; you want the current state. How do you apply the stream correctly, including deletes?",
    solution: "Land the CDC into a <b>Bronze</b> append-only Delta table (keeps full history/replayability). Then run a streaming job with <code>foreachBatch</code>: for each micro-batch, <b>dedupe to the latest change per key</b> (order by the CDC log sequence/LSN, keep last), then <code>MERGE INTO</code> Silver — <code>WHEN MATCHED AND op='d' THEN DELETE</code>, <code>WHEN MATCHED THEN UPDATE SET *</code>, <code>WHEN NOT MATCHED THEN INSERT *</code>. The per-batch dedupe is <b>essential</b>: without it, MERGE can hit 'multiple source rows matched a target row' and fail. Enable <b>CDF</b> on Silver so Gold marts consume only the deltas. The checkpoint makes the whole thing exactly-once across restarts.",
    stack: ["Debezium", "Kafka", "Spark Structured Streaming", "Delta Lake"]
  },
  {
    topic: "deltalake",
    level: "intermediate",
    title: "SCD Type-2 history dimension from CDC",
    problem: "A <code>customers</code> dimension must track history: when an attribute changes, close the old row (set <code>is_current=false</code>, <code>end_ts</code>) and open a new current row — applied from a CDC feed, correct under concurrent loads. A plain upsert would overwrite history. How do you build SCD-2 with MERGE?",
    solution: "SCD-2 needs <b>two effects per change</b>, which is tricky in one MERGE. The standard pattern: stage the batch, then in the MERGE use the source twice — first <code>WHEN MATCHED AND attributes-changed THEN UPDATE SET is_current=false, end_ts=...</code> to close the old row, and drive the <b>insert</b> of the new current row via a source that also contains an 'insert marker' row per changed key (union the changed keys with a null merge-key so they fall into <code>WHEN NOT MATCHED THEN INSERT</code>). Delta's atomic MERGE + optimistic concurrency means no partial application even under concurrent loads. <b>Time travel</b> lets you reconstruct the dimension as of any past load, and CDF exposes changes to downstream marts.",
    stack: ["Kafka", "Spark", "Delta Lake"]
  },
  {
    topic: "deltalake",
    level: "intermediate",
    title: "Choose data layout: partitioning vs Z-Order vs liquid",
    problem: "A new 5 TB <code>events</code> table is queried mostly by <code>event_date</code> range and often filtered by <code>region</code> and <code>customer_id</code>. Your instinct is to partition by <code>(event_date, region, customer_id)</code>. A senior engineer warns that's a trap. What layout do you choose and why?",
    solution: "Don't over-partition. Partitioning by high-cardinality <code>customer_id</code> would create millions of tiny directories → the <b>small-files + metadata explosion</b> that cripples reads (this is the trap). Options: (1) partition only by low-cardinality <code>event_date</code> and <code>OPTIMIZE ... ZORDER BY (region, customer_id)</code> to cluster the filter columns within partitions — good, but Z-Order keys are fixed and need periodic re-run. (2) <b>Liquid clustering</b> — <code>CLUSTER BY (event_date, region, customer_id)</code> — is the modern recommended default: it maintains clustering incrementally, avoids rigid partition directories and skew, and lets you <b>change the keys later</b> without a full rewrite. Prefer liquid clustering for new tables; reserve fixed partitioning for genuinely low-cardinality, always-filtered columns.",
    stack: ["Delta Lake", "Spark", "Databricks SQL"]
  },
  {
    topic: "deltalake",
    level: "intermediate",
    title: "Serve one Delta table to Snowflake and Trino without copies",
    problem: "Data engineering standardizes on Databricks/Delta, but the wider org queries with Snowflake, BigQuery, and Trino, which prefer Apache Iceberg. Leadership refuses to duplicate petabytes into a second format. How do you serve everyone from one physical copy?",
    solution: "Enable <b>UniForm</b> on the Delta tables so Delta generates <b>Iceberg-compatible metadata</b> alongside its own transaction log — <b>one physical copy of Parquet, two metadata views</b>. Spark/Databricks jobs continue to write and <code>MERGE</code> via Delta; external engines read the same files through the Iceberg REST catalog. Governance, lineage, and permissions stay centralized in Unity Catalog. This delivers engine neutrality with <b>no ETL copy and no format migration</b>. <b>Caveat:</b> UniForm's Iceberg metadata is generated asynchronously after Delta commits, so Iceberg readers may lag the latest Delta version slightly — fine for analytics, worth knowing if a consumer needs the absolute freshest state.",
    stack: ["Delta Lake (UniForm)", "Apache Iceberg", "Snowflake", "Trino", "Unity Catalog"]
  },
  {
    topic: "deltalake",
    level: "intermediate",
    title: "Streaming and hourly batch writing the same table",
    problem: "A Bronze <code>events</code> Delta table is appended by a low-latency Structured Streaming job. Separately, an hourly Airflow batch job backfills late-arriving corrections into the same table with a MERGE. Occasionally the batch MERGE fails with a <code>ConcurrentModificationException</code>. How do you let both writers coexist reliably?",
    solution: "This is Delta's <b>optimistic concurrency</b> at work: both writers stage against a snapshot and try to claim the next version; when their file sets overlap, one gets a conflict. Delta already auto-resolves <i>non-overlapping</i> conflicts (e.g., append vs a MERGE touching different files) by re-checking and committing at N+1. The failures come from genuine overlap. Mitigations: (1) <b>partition/cluster to isolate writers</b> — stream appends to today's partition, batch corrects older partitions, so their file sets rarely intersect. (2) Add <b>bounded retry with backoff</b> around the batch MERGE. (3) Scope the MERGE with a partition predicate so Delta can prove disjointness. Serializable isolation is correct here — you're trading a few retries for guaranteed consistency, which is the right trade.",
    stack: ["Delta Lake", "Spark Structured Streaming", "Airflow"]
  },
  {
    topic: "deltalake",
    level: "intermediate",
    title: "Propagate MERGE results to Gold with Change Data Feed",
    problem: "Your Silver <code>customers</code> dimension is updated by frequent MERGEs. A Gold aggregate (revenue-by-segment) currently rebuilds by full-scanning Silver every run — expensive and slow as Silver grows to 500M rows. You want Gold to react to only what changed. What do you enable and how do you consume it?",
    solution: "Enable <b>Change Data Feed</b>: <code>ALTER TABLE customers SET TBLPROPERTIES (delta.enableChangeDataFeed=true)</code>. Now each commit records row-level changes with types <code>insert</code>, <code>update_preimage</code>, <code>update_postimage</code>, <code>delete</code>. Gold reads <b>only the delta</b> between the last processed version and now: <code>spark.read.format('delta').option('readChangeFeed','true').option('startingVersion', last).table('customers')</code>. Apply the pre/post images to incrementally adjust aggregates instead of re-scanning 500M rows. <b>Gotchas:</b> CDF only captures changes made <i>after</i> you enable it (no retroactive history), and update rows come as pre+post pairs you must net out. Track the last-consumed version in a control table so restarts resume correctly.",
    stack: ["Delta Lake (CDF)", "Spark", "dbt"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "deltalake",
    level: "advanced",
    title: "VACUUM broke a long-running Spark read",
    problem: "Analysts run 3-hour Spark jobs against a large Delta table. A DevOps automation runs <code>VACUUM table RETAIN 0 HOURS</code> nightly to save storage. Intermittently, long jobs now fail mid-flight with <code>FileNotFoundException: part-....parquet</code>. Data engineers insist 'the data is fine.' What's actually happening and how do you fix it permanently?",
    solution: "Classic VACUUM foot-gun. A reader resolves the file list from a snapshot at query start, then reads those Parquet files over the next 3 hours. <code>VACUUM RETAIN 0 HOURS</code> physically deletes files no longer referenced by the <i>latest</i> version — including files an <b>in-flight reader is still using</b> — so the reader hits <code>FileNotFoundException</code>. Delta blocks sub-7-day retention by default precisely for this reason; someone disabled the safety check (<code>spark.databricks.delta.retentionDurationCheck.enabled=false</code>) to force <code>RETAIN 0</code>. <b>Fix:</b> restore the default and set retention to comfortably exceed your longest read + your time-travel needs (e.g., <code>RETAIN 168 HOURS</code> or more). Never chase storage savings below the retention window that active readers and time travel require.",
    stack: ["Delta Lake", "Spark"]
  },
  {
    topic: "deltalake",
    level: "advanced",
    title: "MERGE is slow and rewriting the whole table",
    problem: "A nightly MERGE upserts ~200k changed rows into a 2 TB <code>orders</code> Delta table. It takes 90 minutes and metrics show it rewrote nearly every file, even though only ~0.01% of rows changed. Reads afterward are fine, but the MERGE cost is unacceptable. Diagnose the root cause and give three levers to fix it.",
    solution: "The MERGE is doing a <b>full copy-on-write rewrite</b> because the changed rows are <b>scattered across almost every file</b> — with no clustering on the merge key, matched rows touch nearly all files, so Delta rewrites them all. Levers: (1) <b>Cluster/Z-Order on the merge key</b> (e.g. <code>order_id</code>) so changed rows co-locate into few files → the MERGE rewrites a fraction. (2) <b>Enable deletion vectors</b> (merge-on-read): updates/deletes write a compact bitmap instead of rewriting whole files, slashing write amplification; a later OPTIMIZE purges them. (3) <b>Narrow the MERGE scope</b> with a partition/range predicate in the ON clause (e.g. only recent order dates) so Delta prunes files it can prove won't match. Root cause is <b>data layout vs. merge key mismatch</b>, not MERGE itself.",
    stack: ["Delta Lake", "Spark", "Databricks"]
  },
  {
    topic: "deltalake",
    level: "advanced",
    title: "Exactly-once streaming MERGE without duplicate side effects",
    problem: "A streaming job uses <code>foreachBatch</code> to MERGE each micro-batch into a Silver table, and also pushes the same batch to an external API. After a worker crash and restart, some rows appear twice in Silver and some API calls fired twice. The MERGE is idempotent-looking. Why do duplicates still happen, and how do you make the whole batch exactly-once?",
    solution: "<code>foreachBatch</code> guarantees <b>at-least-once</b>, not exactly-once: on retry, the <i>same</i> <code>batchId</code> can be re-delivered. A MERGE keyed on a business id is idempotent for the <b>Delta write</b> (re-applying the same upsert converges), so Silver duplicates usually mean the merge key isn't truly unique per row, or an append path sneaks in — audit for that. The <b>external API</b> is the real problem: it's a non-transactional side effect, so a re-run refires it. Fix: make side effects idempotent by keying on the deterministic <code>batchId</code> (or an idempotency token per record) so the API dedupes replays, and/or record processed <code>batchId</code>s in a Delta control table checked before firing. <b>Principle:</b> Delta gives you transactional exactly-once <i>into Delta</i>; anything outside Delta must be made idempotent yourself.",
    stack: ["Delta Lake", "Spark Structured Streaming", "Kafka"]
  },
  {
    topic: "deltalake",
    level: "advanced",
    title: "Concurrent OPTIMIZE and MERGE conflict storm",
    problem: "You scheduled hourly <code>OPTIMIZE ZORDER</code> for compaction, but it now collides with a continuous MERGE pipeline: both touch the same hot partition, and you're seeing frequent <code>ConcurrentModificationException</code> where OPTIMIZE loses (or forces the MERGE to retry), wasting compute. Why do these two specifically conflict, and how do you make compaction coexist with writes?",
    solution: "OPTIMIZE rewrites existing files into larger ones — it issues <code>remove</code>+<code>add</code> for files in the partition. A concurrent MERGE that <code>remove</code>s or reads those same files sees the file set change underneath it, so under serializable isolation one side <b>conflicts and must retry</b>; because OPTIMIZE is a big long transaction, it often loses the race repeatedly. Fixes: (1) <b>Scope OPTIMIZE away from the write hot-spot</b> — compact only older/cold partitions the stream isn't writing (<code>OPTIMIZE t WHERE day < today</code>). (2) Prefer <b>liquid clustering</b>, which maintains clustering incrementally and reduces the need for big blocking OPTIMIZE runs. (3) Enable <b>deletion vectors</b> so writes rewrite fewer files, shrinking the overlap window. (4) Run compaction in a low-write window. The lesson: compaction and writes contend on the same files — separate them in space (partitions) or time.",
    stack: ["Delta Lake", "Spark", "Airflow"]
  },
  {
    topic: "deltalake",
    level: "advanced",
    title: "Time travel says the version exists but reads fail",
    problem: "Compliance needs data as of 45 days ago: <code>SELECT * FROM ledger VERSION AS OF 512</code>. <code>DESCRIBE HISTORY</code> still lists version 512, but the query fails with missing-file errors. Meanwhile a query at version 900 works fine. How can history know about a version whose data is unreadable, and how do you prevent this before the next audit?",
    solution: "Two independent retentions are being conflated. <b>Log retention</b> (<code>delta.logRetentionDuration</code>, 30 days default) governs how far back <code>DESCRIBE HISTORY</code> and the commit JSONs go — but 512 showing up suggests a checkpoint/log still references it. <b>VACUUM retention</b> governs how long the <i>data files</i> survive. Version 512's <code>add</code> files were <b>tombstoned by later rewrites and then VACUUMed away</b> because vacuum retention (say 7 days) was shorter than the 45-day travel need — so the log still names files the object store no longer holds. Time travel is only guaranteed while <b>both</b> the log and the underlying files survive. <b>Prevention:</b> for compliance, set VACUUM retention (and log retention) to exceed your audit window — e.g. retain 60+ days — or periodically <code>CLONE</code>/snapshot required versions into frozen tables so their files are pinned independently.",
    stack: ["Delta Lake", "Databricks"]
  },
  {
    topic: "deltalake",
    level: "advanced",
    title: "Streaming source silently skips MERGE'd updates",
    problem: "A downstream Structured Streaming job reads a Silver Delta table as a source and copies new data to Gold. It works for appends, but rows updated by an upstream MERGE never show up in Gold — and sometimes the stream <b>fails</b> complaining about data changes. The upstream team insists the updates committed. What's going on and how do you make the downstream see updates?",
    solution: "A Delta streaming <b>source only emits appended data by default</b>. A MERGE that UPDATEs or DELETEs produces <code>remove</code>+<code>add</code> actions that aren't pure appends, so the stream either <b>ignores</b> them (missed updates) or <b>errors</b> because it detects a non-append data change in a file it hasn't processed. Two correct paths: (1) Use <b>Change Data Feed</b> as the source — <code>readChangeFeed=true</code> — so the downstream receives every insert/update/delete row and can apply them to Gold properly (the right choice when you need updates). (2) If you truly only want to tolerate the change and keep appending, set <code>ignoreChanges</code>/<code>ignoreDeletes</code> — but understand these can <b>re-emit whole rewritten files</b>, causing duplicates downstream that you must dedupe. <b>Root cause:</b> a plain Delta stream source is append-oriented; propagating mutations requires CDF.",
    stack: ["Delta Lake (CDF)", "Spark Structured Streaming"]
  }
);
