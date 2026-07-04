window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "spark",
    level: "beginner",
    title: "collect() blows up the driver",
    problem: "A junior teammate runs <code>df.collect()</code> on a 40 GB DataFrame to \"look at the data\" and the job dies with <code>java.lang.OutOfMemoryError</code> on the driver. The cluster has 20 executors with plenty of memory. Why does it fail, and what should they do instead?",
    solution: "<code>collect()</code> pulls <b>every partition back to the single driver JVM</b>, so cluster size is irrelevant — the 40 GB has to fit in one process. Use <code>df.show(20)</code> or <code>df.take(5)</code> to inspect, <code>df.count()</code> for size, and <b>write to storage</b> (Parquet/Delta) rather than collecting when you actually need the full result. If you truly must iterate locally, <code>toLocalIterator()</code> streams one partition at a time instead of materializing everything at once. Reserve <code>collect()</code> for small, already-aggregated results.",
    stack: ["Spark"]
  },
  {
    topic: "spark",
    level: "beginner",
    title: "groupByKey vs reduceByKey for a word count",
    problem: "You're summing counts per key over a large RDD. One reviewer wrote <code>rdd.groupByKey().mapValues(sum)</code>, another wrote <code>rdd.reduceByKey(lambda a,b: a+b)</code>. Both give the right answer; the first is far slower and sometimes spills. Which do you ship and why?",
    solution: "Ship <b>reduceByKey</b>. It does a <b>map-side combine</b>: each partition partially aggregates before the shuffle, so only one partial value per key per partition crosses the network. <code>groupByKey</code> shuffles <i>every</i> value for a key to one node first, then reduces — huge network traffic and a real OOM/spill risk when a key is hot. Same lesson applies in the DataFrame API: a <code>groupBy().agg()</code> already does partial aggregation, so prefer built-in aggregates over manual collect-then-reduce.",
    stack: ["Spark"]
  },
  {
    topic: "spark",
    level: "beginner",
    title: "Why nothing runs until write()",
    problem: "An analyst chains ten <code>filter</code>/<code>select</code>/<code>withColumn</code> calls and notices the script returns \"instantly\" — but the moment they add <code>.write.parquet(...)</code> it runs for 8 minutes. They think Spark is broken. Explain what's happening.",
    solution: "Transformations are <b>lazy</b>: <code>filter</code>, <code>select</code>, <code>withColumn</code> only build a logical plan (a DAG), they don't touch data. Only an <b>action</b> — <code>write</code>, <code>count</code>, <code>show</code>, <code>collect</code> — triggers execution. Laziness is a feature: Catalyst sees the whole chain at once and can push filters down to the scan, prune unused columns, and reorder joins before any data moves. The gotcha: if you call multiple actions on the same un-cached DataFrame, the whole lineage <b>re-executes each time</b> — cache it if you reuse it.",
    stack: ["Spark"]
  },
  {
    topic: "spark",
    level: "beginner",
    title: "Broadcast a tiny dimension to skip a shuffle",
    problem: "You join a 2 TB clickstream fact to a 30 MB country-code lookup. The default plan shuffles the 2 TB table across the network and the stage takes forever. What single change fixes it, and what's the risk if the \"small\" table isn't actually small?",
    solution: "Wrap the lookup in <code>broadcast(dim)</code> so Spark ships the 30 MB table to every executor and does a <b>broadcast hash join</b> — no shuffle of the 2 TB fact at all. Spark auto-broadcasts under <code>spark.sql.autoBroadcastJoinThreshold</code> (10 MB default), so either raise that or force it explicitly. The risk: broadcasting a table that's actually large (or whose size Spark underestimates) blows up executor memory or the driver while collecting it — only broadcast tables that comfortably fit in each executor's heap.",
    stack: ["Spark"]
  },
  {
    topic: "spark",
    level: "beginner",
    title: "Thousands of tiny Parquet files",
    problem: "Your daily job writes output with <code>spark.sql.shuffle.partitions=200</code>, producing 200 files of ~4 MB each per partition folder. Downstream reads have become painfully slow and your S3 bill for LIST/GET calls is climbing. What's wrong and how do you fix the write?",
    solution: "This is the <b>small-files problem</b>: each task writes its own file, so 200 partitions after a shuffle means 200 tiny files. Tiny files kill read throughput (per-file open overhead, poor Parquet row-group efficiency) and rack up object-store request costs. Fix by <code>coalesce(n)</code> (or <code>repartition(n)</code>) before writing so each file is ~128 MB–1 GB. Prefer <b>coalesce</b> when reducing partition count since it avoids a full shuffle. Only <code>partitionBy</code> low-cardinality columns (like date), or you get a directory explosion on top of the file explosion.",
    stack: ["Spark", "S3"]
  },
  {
    topic: "spark",
    level: "beginner",
    title: "Reading dirty CSV without failing the job",
    problem: "A nightly CSV feed occasionally contains malformed rows (extra delimiters, bad types). Right now one bad row fails the entire 6-hour job. Analysts still want the good rows loaded, but data engineers need to see what was dropped. How do you configure the read?",
    solution: "Provide an explicit <code>StructType</code> schema (never <code>inferSchema</code> in production — it triggers a full extra scan and guesses types) and use <b>PERMISSIVE</b> mode (the default): good columns parse, unparseable ones become null, and the raw bad row lands in a <code>_corrupt_record</code> column. To capture rejects for engineers, set <code>badRecordsPath</code> so malformed rows are written aside for inspection. Use <code>DROPMALFORMED</code> only if silently discarding is acceptable, and <code>FAILFAST</code> for contract-critical feeds where any bad row must halt the pipeline.",
    stack: ["Spark"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "spark",
    level: "intermediate",
    title: "Batch ETL: OLTP → HDFS → Spark → Hive",
    problem: "Every night you must pull incremental sales from a MySQL OLTP DB, clean and conform them, and publish date-partitioned tables for BI on Hive — without re-reading the full history each run. Design the pipeline and justify each hop.",
    solution: "Extract only rows past the last <b>high-water mark</b> (max <code>updated_at</code>) via Spark JDBC (or Sqoop) with a bounded partition column so the source read is parallel, landing Parquet in HDFS. Spark then cleans (<code>na.fill</code>, <code>dropDuplicates</code> on business keys, trims/casts) and routes malformed rows to a quarantine path via <code>badRecordsPath</code>, conforms small dimensions with <code>broadcast</code> joins, and writes <code>partitionBy('sale_date').saveAsTable</code> into the Hive metastore. Airflow orchestrates Extract → Spark → a data-quality gate → Hive refresh, and persists the new watermark only after the DQ check passes so a failed run is safely retryable.",
    stack: ["Spark", "Hive", "HDFS", "Airflow"]
  },
  {
    topic: "spark",
    level: "intermediate",
    title: "Bronze → Silver → Gold on Delta",
    problem: "Raw semi-structured JSON/CSV lands hourly in S3. Downstream analysts need clean, deduplicated, query-fast tables, and data scientists need the untouched raw for replay. How do you layer this so you never lose raw data and never expose dirty data?",
    solution: "Use the <b>medallion</b> pattern on Delta. <b>Bronze</b>: append raw as-is with PERMISSIVE mode (keep <code>_corrupt_record</code>) — immutable replay source, never transformed. <b>Silver</b>: enforce a <code>StructType</code>, <code>dropDuplicates</code> on business keys, standardize casing/dates, quarantine bad rows, <code>partitionBy</code> a date column. <b>Gold</b>: business aggregates and conformed dimensions via broadcast joins, <code>coalesce</code> to right-size files, exposed as Glue/Hive tables. Because each layer is a separate Delta table, reprocessing Silver never touches Bronze, and a schema change only requires replaying downstream — not re-ingesting the source.",
    stack: ["Spark", "Delta Lake", "S3", "Airflow"]
  },
  {
    topic: "spark",
    level: "intermediate",
    title: "Partition pruning vs bucketing on write",
    problem: "A 5 TB events table is queried two ways: (a) analysts filter by <code>event_date</code>, and (b) a pipeline repeatedly joins it to a users table on <code>user_id</code>. You can control the physical layout. How do you lay it out to serve both, and what's the trap?",
    solution: "These want different physical strategies. For (a), <code>partitionBy('event_date')</code> gives a directory-per-date layout so date filters do <b>partition pruning</b> and skip irrelevant data entirely — great for a low-cardinality filter column. For (b), <code>bucketBy(N, 'user_id')</code> (with <code>sortBy</code>) hashes rows into a fixed number of pre-sorted buckets so the recurring join is <b>shuffle-free</b> when both sides share the bucketing. The trap: <b>never partition on a high-cardinality column</b> like <code>user_id</code> — millions of tiny directories destroy the metastore and read performance. Combine partition-by-date with bucket-by-user for the best of both.",
    stack: ["Spark", "Hive"]
  },
  {
    topic: "spark",
    level: "intermediate",
    title: "Kafka → Spark → Delta with exactly-once",
    problem: "You stream order events from Kafka and must land them in a Delta table with <b>no duplicates and no loss</b> even if the streaming job crashes and restarts mid-batch. A teammate suggests just committing Kafka offsets after each write. Why is that fragile, and what's the correct design?",
    solution: "Committing offsets separately from the write is a <b>two-phase problem</b>: crash between the write and the offset commit and you reprocess (duplicates) or drop (loss). Instead, let Structured Streaming own recovery via a <b>checkpointLocation</b>: it atomically records the Kafka offsets processed in each micro-batch alongside the sink commit. Delta's write is transactional, and the Delta sink is idempotent per batch ID, so a restart replays the exact in-flight batch and reproduces the same commit — <b>exactly-once</b> end to end. Never share one checkpoint dir across two queries, and never delete it to \"reset\" without understanding you'll reprocess from the earliest/ latest offset per your <code>startingOffsets</code>.",
    stack: ["Kafka", "Spark", "Delta Lake"]
  },
  {
    topic: "spark",
    level: "intermediate",
    title: "cache() that made the job slower",
    problem: "An engineer added <code>df.cache()</code> to \"speed things up\" but the job got slower and executors started spilling to disk. The DataFrame is read exactly once downstream. Diagnose the mistake and state the rule for when caching helps.",
    solution: "Caching only pays off when a dataset is <b>reused across multiple actions</b>. Here it's read once, so <code>cache()</code> added a full materialization pass and consumed executor memory that other operations needed — evicting real work to disk (the spills). The rule: cache a DataFrame that feeds two or more branches/actions <i>and</i> whose recomputation is expensive; otherwise skip it. When you do cache, use <code>MEMORY_AND_DISK</code> (the DataFrame default) so eviction degrades gracefully, force materialization once (<code>count()</code>) if timing matters, and always <code>unpersist()</code> when done to free the block manager.",
    stack: ["Spark"]
  },
  {
    topic: "spark",
    level: "intermediate",
    title: "Python UDF vs pandas_udf vs built-in",
    problem: "A transformation applies a moderately complex string-normalization to a 500 M-row column. The current Python UDF makes the stage 8x slower than the rest of the pipeline. You have three options: keep the UDF, switch to a <code>pandas_udf</code>, or express it with built-in functions. How do you decide?",
    solution: "Prefer <b>built-in functions</b> whenever the logic can be expressed with <code>regexp_replace</code>, <code>lower</code>, <code>translate</code>, etc. — they run in the JVM, are visible to Catalyst (pushdown, codegen), and never cross the Python boundary. A plain <b>Python UDF</b> is the worst: row-by-row, serialized JVM↔Python per row, opaque to the optimizer — exactly your 8x. If the logic genuinely can't be vectorized into built-ins, use a <b>pandas_udf</b>: it processes data in Arrow batches, amortizing serialization and running vectorized pandas ops, typically an order of magnitude faster than a scalar UDF while still allowing custom Python.",
    stack: ["Spark"]
  },
  {
    topic: "spark",
    level: "intermediate",
    title: "Delta vs Iceberg for a shared lakehouse table",
    problem: "Your platform team must pick a table format for a multi-engine lakehouse: Spark writes it hourly, but Trino, Flink, and Snowflake external tables all read it, and you need schema evolution plus time travel. Delta or Iceberg — how do you reason about it?",
    solution: "Both give ACID, schema evolution, and time travel over Parquet, so decide on <b>ecosystem and engine neutrality</b>. <b>Delta</b> is the smoothest if you're Spark/Databricks-centric and want the richest Spark tooling (OPTIMIZE, Z-ORDER, deep MERGE support). <b>Iceberg</b> is the stronger choice for a <i>truly multi-engine</i> shop: its hidden partitioning and engine-agnostic spec have first-class support in Trino, Flink, Snowflake, and Spark alike, avoiding lock-in to one writer. Given four independent readers here, Iceberg's neutrality usually wins; but if the org is already all-in on Databricks, Delta's maturity and Snowflake's growing Iceberg-and-Delta support both keep the door open — match the format to where the <b>writes</b> and the operational tooling live.",
    stack: ["Spark", "Iceberg", "Delta Lake", "Snowflake"]
  },
  {
    topic: "spark",
    level: "intermediate",
    title: "Idempotent daily load that survives retries",
    problem: "Your Airflow-scheduled Spark job appends each day's data to a Snowflake table. Occasionally the task is retried after a partial failure, and you get duplicate rows for that day. How do you make the daily load idempotent without full-table dedup every run?",
    solution: "Make the write <b>overwrite the target partition</b> rather than blindly append. Compute the batch for a single logical date, then use <code>replaceWhere</code> (Delta) or <code>INSERT OVERWRITE</code> / a <code>MERGE</code> keyed on the date (Snowflake) so re-running the same date <b>replaces</b> its slice instead of adding to it — a retry produces the identical end state. Pair this with an Airflow <b>execution_date</b>-driven parameter so the job is a pure function of the date, and only advance the watermark after the DQ gate passes. This is far cheaper and safer than scanning the whole table to dedup after the fact.",
    stack: ["Spark", "Snowflake", "Airflow", "Delta Lake"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "spark",
    level: "advanced",
    title: "One task runs for hours: diagnosing skew",
    problem: "A join of clicks to a campaign dimension has 199 tasks finish in 2 minutes and 1 task run for 3 hours with heavy disk spill. AQE is on. One mega-campaign holds 60% of all clicks. Walk through confirming the root cause and fixing it when AQE alone isn't enough.",
    solution: "Confirm in the Spark UI: a single straggler task with input/shuffle-read far above the median and large spill = classic <b>hot-key skew</b>. AQE's <code>skewJoin</code> can split a skewed partition, but it needs the skew to exceed its thresholds and both sides to be shuffled — if the plan already broadcast or the skew is extreme, it may not trigger. The robust fix is <b>salting</b>: add <code>salt = floor(rand()*N)</code> to the hot side's key, and on the small side <code>explode</code> an array <code>0..N-1</code> so every salted key finds a match; join on <code>(campaign_id, salt)</code>, then drop salt. This spreads the one hot key across N tasks. Tune N to the skew ratio — too small doesn't help, too large over-fragments the non-hot keys.",
    stack: ["Spark"]
  },
  {
    topic: "spark",
    level: "advanced",
    title: "Executor OOM that isn't fixed by more memory",
    problem: "A job keeps dying with <code>ExecutorLostFailure</code> / container killed by YARN for exceeding memory. You've already doubled <code>spark.executor.memory</code> twice and it still fails at the same stage. What are the real root causes, and how do you actually fix it?",
    solution: "Blindly raising heap rarely helps because the killer is usually <b>per-partition data volume or skew</b>, not total memory. Investigate: (1) too few shuffle partitions → each task holds too much, so raise <code>spark.sql.shuffle.partitions</code> so partitions are ~100–200 MB; (2) skew → one partition dwarfs the rest (salt it); (3) a wide <code>groupBy</code>/<code>collect_list</code> materializing huge rows; (4) an over-eager <code>broadcast</code> of a not-actually-small table. Also note YARN kills for <b>off-heap/overhead</b> overruns — bump <code>spark.executor.memoryOverhead</code> for heavy shuffle/Python. The mental model: fix the <b>partition size distribution</b> first; memory is the last lever, not the first.",
    stack: ["Spark"]
  },
  {
    topic: "spark",
    level: "advanced",
    title: "Real-time fraud: state, late data, and recovery",
    problem: "Card transactions stream through Kafka; you must flag velocity-spike fraud within seconds, enrich against a risk dimension, tolerate events arriving up to 10 minutes late, survive executor loss, and land results for analysts — all without unbounded state growth. Design it and name the failure modes.",
    solution: "Structured Streaming <code>readStream</code> from Kafka with a <b>checkpointLocation</b> for exactly-once recovery. Parse JSON, <code>withWatermark('event_time','10 minutes')</code> so windowed velocity aggregations <b>drop state older than the watermark</b> — this is what bounds memory; without it, state grows forever and the job eventually OOMs. <code>broadcast</code> the small risk dimension for a shuffle-free enrichment join, score, and <code>writeStream</code> to Delta in append mode. Failure modes to guard: (1) late data beyond 10 min is silently dropped — tune the watermark to the real lateness SLA; (2) the small-files problem from micro-batch writes — run Delta <code>OPTIMIZE</code>/compaction on a schedule; (3) a poison message crashing the stream — parse defensively and dead-letter bad records rather than failing the query.",
    stack: ["Kafka", "Spark", "Delta Lake", "Airflow"]
  },
  {
    topic: "spark",
    level: "advanced",
    title: "When to checkpoint vs cache to break lineage",
    problem: "An iterative job (100 iterations of a graph/ML update) starts fast but each iteration gets slower and the DAG in the UI grows enormous; eventually it fails with a <code>StackOverflowError</code> during plan compilation. Caching didn't help. What's happening and what fixes it?",
    solution: "The problem is <b>runaway lineage</b>: each iteration appends to the logical plan, so by iteration 100 Spark must compile and (on any failure) recompute a 100-deep DAG — the exploding plan is what overflows the stack. <code>cache()</code> materializes data but <b>keeps the lineage</b>, so the plan still grows. The fix is <b>checkpointing</b>: it writes the intermediate result to reliable storage and <b>truncates the lineage</b> — subsequent iterations start from the checkpoint, not the origin. Checkpoint every few iterations (it costs a write, so not every one). This is the same mechanism that makes Structured Streaming recoverable; the trade is durability/lineage-truncation against the I/O cost of persisting to HDFS/S3.",
    stack: ["Spark"]
  },
  {
    topic: "spark",
    level: "advanced",
    title: "AQE didn't kick in — why the plan is still bad",
    problem: "You enabled <code>spark.sql.adaptive.enabled=true</code> expecting Spark to auto-fix a shuffle-heavy sort-merge join and coalesce your 200 tiny post-shuffle partitions, but the physical plan and runtime are unchanged. What conditions must hold for AQE to actually re-optimize, and what could be blocking it?",
    solution: "AQE re-optimizes <b>at stage boundaries using real shuffle statistics</b> — so it only helps plans that <i>have</i> a shuffle to observe. Check: (1) is there actually a shuffle stage? A broadcast-only or single-stage plan gives AQE nothing to adjust. (2) Coalescing partitions needs <code>spark.sql.adaptive.coalescePartitions.enabled</code> and is bounded by <code>advisoryPartitionSizeInBytes</code>. (3) The sort-merge→broadcast conversion only fires if a side's <b>runtime</b> size falls under the broadcast threshold — if stats are stale or the side is genuinely large, it won't. (4) Some sources (cached plans, certain V2 writes) short-circuit re-planning. Confirm via the SQL tab that the final plan shows <code>AQEShuffleRead</code> nodes; if absent, AQE never engaged and you must tune shuffle partitions manually.",
    stack: ["Spark"]
  },
  {
    topic: "spark",
    level: "advanced",
    title: "Streaming small-files vs latency tradeoff",
    problem: "A Structured Streaming job writing to a Delta/Iceberg lake on S3 hits a 5-second latency SLA with a 2-second trigger — but after a week the table has millions of tiny files and batch readers (Snowflake external tables, Trino) have slowed to a crawl. Compaction jobs keep colliding with the writer. How do you resolve the tension?",
    solution: "This is the fundamental <b>latency-vs-file-size tradeoff</b>: short triggers meet the SLA but each micro-batch writes tiny files. Don't fight it at the writer's expense of the SLA. Instead: (1) keep the low-latency stream, but run <b>async compaction</b> — Delta <code>OPTIMIZE</code> (with Z-ORDER on the common filter column) or Iceberg <code>rewrite_data_files</code> — on a schedule, relying on the format's ACID/optimistic-concurrency to coordinate with the writer so they don't corrupt each other. (2) Raise the trigger interval to the largest the SLA tolerates to cut file count at the source. (3) Partition sensibly so compaction and pruning stay cheap. The key insight: solve small files <b>downstream with transactional compaction</b>, not by slowing the stream — the table format's snapshot isolation is exactly what lets compaction and ingestion run concurrently.",
    stack: ["Spark", "Delta Lake", "Iceberg", "S3", "Snowflake"]
  }
);
