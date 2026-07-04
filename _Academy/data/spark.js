window.TOPICS = window.TOPICS || [];
window.TOPICS.push({
  id: "spark",
  name: "Apache Spark",
  icon: "⚡",
  color: "#E25A1C",
  tagline: "Unified in-memory engine for large-scale distributed batch & streaming data processing.",
  sections: [
    {
      title: "What is Spark & why it's fast",
      body: "Spark is a unified, open-source, <b>in-memory</b> distributed compute engine for batch and streaming data plus ML. It beats Hadoop MapReduce because it keeps intermediate results in memory and pipelines operations, while MapReduce writes to disk between every map and reduce. Spark ships no storage or cluster manager of its own — you plug in HDFS/S3/ADLS for storage and YARN/K8s/Mesos/Standalone for scheduling.",
      code: { lang: "python", src: "from pyspark.sql import SparkSession\nspark = (SparkSession.builder\n         .appName('ETLProcess')\n         .config('spark.sql.adaptive.enabled', 'true')\n         .getOrCreate())" }
    },
    {
      title: "RDD vs DataFrame vs Dataset",
      body: "<b>RDD</b> = low-level, immutable, partitioned collection with lineage-based fault tolerance; no optimizer. <b>DataFrame</b> = distributed table with named columns, schema, and Catalyst/Tungsten optimization — the best default in PySpark. <b>Dataset</b> = strongly-typed DataFrame (<code>Dataset[T]</code>), compile-time type safety, but <b>Scala/Java only</b> (no Python)."
    },
    {
      title: "Transformations vs Actions (lazy)",
      body: "<b>Transformations</b> (<code>map</code>, <code>filter</code>, <code>select</code>, <code>join</code>) are <b>lazy</b> — they only build the execution plan. <b>Actions</b> (<code>collect</code>, <code>count</code>, <code>show</code>, <code>write</code>) trigger execution and return a value to the driver. Laziness lets Spark optimize the whole DAG before running — e.g. reading only the first line of a 2 GB file instead of loading it all."
    },
    {
      title: "Narrow vs Wide transformations",
      body: "<b>Narrow</b>: each input partition feeds one output partition, <b>no shuffle</b> (<code>map</code>, <code>filter</code>, <code>union</code>) — fast, pipelined within a stage. <b>Wide</b>: input partitions feed many outputs, <b>requires a shuffle</b> (<code>groupByKey</code>, <code>join</code>, <code>distinct</code>, <code>repartition</code>) — defines a <b>stage boundary</b> and is the main cost driver."
    },
    {
      title: "DAG, Lineage & Catalyst/Tungsten",
      body: "On an action, Spark builds a <b>DAG</b> of stages/tasks; the DAGScheduler splits it at shuffle boundaries and the TaskScheduler launches tasks. The <b>lineage graph</b> records dependencies so lost partitions are recomputed (fault tolerance without replication). <b>Catalyst</b> optimizes the query (predicate pushdown, column pruning, join reorder); <b>Tungsten</b> handles off-heap memory + whole-stage code generation for CPU efficiency."
    },
    {
      title: "Cluster architecture",
      body: "Master–slave. The <b>Driver</b> (master) creates the SparkSession, builds the DAG, breaks work into job→stage→task, schedules and gathers results — <b>single point of failure</b>. <b>Executors</b> (JVMs on workers) run tasks (one per core per partition) and cache data. The <b>Cluster Manager</b> (YARN/K8s/Mesos/Standalone) allocates resources and restarts failed tasks."
    },
    {
      title: "Partitioning, shuffle & repartition/coalesce",
      body: "A <b>shuffle</b> physically moves data across the network for wide ops — disk I/O + serialization + network, the top bottleneck. Tune <code>spark.sql.shuffle.partitions</code> (default 200) so each partition ≈ 100–200 MB. <b>repartition(n)</b> = full shuffle to n equal partitions (up or down). <b>coalesce(n)</b> = minimizes shuffle, decrease only — use before writing to avoid tiny files.",
      code: { lang: "python", src: "df.repartition(10, 'key')   # full shuffle, redistribute\ndf.coalesce(1)              # merge partitions, no full shuffle\nspark.conf.set('spark.sql.shuffle.partitions', 400)" }
    },
    {
      title: "Joins & data skew",
      body: "<b>Broadcast hash join</b>: small side (< 10 MB default) shipped to every executor — no shuffle; force with <code>broadcast(df)</code>. <b>Sort-merge join</b>: both large sides shuffled + sorted. <b>Skew</b> (one hot key) makes one task run forever — fix by broadcasting, enabling AQE skew join, or <b>salting</b> the key.",
      code: { lang: "python", src: "from pyspark.sql.functions import broadcast\ndf_fact.join(broadcast(df_dim), 'id')   # no shuffle of the big table" }
    },
    {
      title: "Caching & persistence",
      body: "Persisting reuses a dataset across actions instead of recomputing (often >10x faster). <code>cache()</code> = <code>persist(MEMORY_AND_DISK)</code> for DataFrames. <code>persist(level)</code> picks a storage level: MEMORY_ONLY, MEMORY_ONLY_SER, MEMORY_AND_DISK, DISK_ONLY, and replicated <code>_2</code> variants. Always <code>unpersist()</code> when done.",
      code: { lang: "python", src: "df.cache()\ndf.persist(StorageLevel.MEMORY_AND_DISK_SER)\ndf.unpersist()" }
    },
    {
      title: "Spark SQL, tables & views",
      body: "Register a DataFrame as a view and query with SQL, all optimized by Catalyst. <b>Managed</b> tables: Spark owns data+metadata, DROP deletes both. <b>External</b> tables: you own the data <code>LOCATION</code>, DROP removes only metadata. <b>Temp view</b> = session-scoped; <b>global temp view</b> = all sessions in the app (via <code>global_temp</code>).",
      code: { lang: "sql", src: "-- df.createOrReplaceTempView('employees')\nSELECT dept, AVG(salary) AS avg_sal\nFROM employees\nWHERE salary > 3000\nGROUP BY dept;" }
    },
    {
      title: "Window functions",
      body: "Window functions compute per-row values over a partition without collapsing rows — ranking, running totals, moving averages, lag/lead. Define a <code>Window</code> with <code>partitionBy</code> + <code>orderBy</code> (and optionally a frame) and apply an aggregate over it.",
      code: { lang: "python", src: "from pyspark.sql.window import Window\nfrom pyspark.sql import functions as F\nw = Window.partitionBy('dept').orderBy(F.col('salary').desc())\ndf = df.withColumn('rank', F.rank().over(w)) \\\n       .withColumn('row_num', F.row_number().over(w))" }
    },
    {
      title: "Structured Streaming",
      body: "Treat a stream as an unbounded table. <code>readStream</code> from Kafka/files, use <code>withWatermark</code> to bound state for late data, aggregate over event-time windows, then <code>writeStream</code> with a <b>checkpointLocation</b> for exactly-once recovery and an output mode (append/update/complete).",
      code: { lang: "python", src: "stream = (spark.readStream.format('kafka')\n          .option('subscribe', 'events').load())\n(stream.withWatermark('event_time', '10 minutes')\n       .groupBy(F.window('event_time', '5 minutes')).count()\n       .writeStream.format('console').outputMode('update')\n       .option('checkpointLocation', '/chk/events').start())" }
    }
  ],
  flashcards: [
    { front: "RDD", back: "Resilient Distributed Dataset — immutable, partitioned, fault-tolerant collection; recovers lost partitions via lineage." },
    { front: "Lazy evaluation", back: "Transformations don't run until an action is called, letting Spark optimize the whole DAG at once." },
    { front: "Narrow transformation", back: "One input partition → one output partition, no shuffle (map, filter, union)." },
    { front: "Wide transformation", back: "Input partitions → many outputs, requires a shuffle and creates a stage boundary (groupByKey, join, distinct)." },
    { front: "Action", back: "Triggers execution and returns a value to the driver or writes output (collect, count, show, write)." },
    { front: "DAG", back: "Directed Acyclic Graph of stages/tasks that Spark schedules when an action fires." },
    { front: "Lineage graph", back: "Logical dependency chain used to recompute lost partitions — fault tolerance without replication." },
    { front: "Catalyst", back: "Spark SQL's query optimizer: predicate pushdown, column pruning, join reordering, cost-based physical plan selection." },
    { front: "Tungsten", back: "Execution backend: off-heap memory management + whole-stage code generation for CPU efficiency." },
    { front: "Driver", back: "Master process — builds the DAG, schedules tasks, gathers results; single point of failure." },
    { front: "Executor", back: "Worker JVM that runs tasks (one per core per partition) and caches data; lives for the app's lifetime." },
    { front: "Shuffle", back: "Network redistribution of data for wide ops; the biggest performance cost. Controlled by spark.sql.shuffle.partitions." },
    { front: "repartition vs coalesce", back: "repartition = full shuffle, up/down; coalesce = minimal shuffle, decrease only." },
    { front: "reduceByKey vs groupByKey", back: "reduceByKey does map-side combine (less shuffle) — always prefer it over groupByKey." },
    { front: "Broadcast join", back: "Ships a small table (<10MB) to every executor to avoid shuffling the large one; force with broadcast(df)." },
    { front: "Data skew fix: salting", back: "Append a random suffix to a hot key to spread it across partitions, join on the salted key, then drop the salt." },
    { front: "AQE", back: "Adaptive Query Execution re-optimizes at runtime: coalesces partitions, converts to broadcast, splits skew (Spark 3.x)." },
    { front: "cache() vs persist()", back: "cache() = persist(MEMORY_AND_DISK) for DataFrames; persist() lets you choose the storage level." },
    { front: "Corrupted-record read modes", back: "PERMISSIVE (nulls + _corrupt_record), DROPMALFORMED (drop bad rows), FAILFAST (throw on first bad row)." },
    { front: "Watermark (streaming)", back: "Tells Spark how late data can arrive so old state is dropped, bounding memory for windowed aggregations." },
    { front: "SparkSession vs SparkContext", back: "SparkSession (2.0+) is the unified entry point supporting DataFrames; SparkContext is the low-level cluster connection for RDDs." },
    { front: "Managed vs External table", back: "Managed: Spark owns data+metadata, DROP deletes both. External: you own the data path, DROP deletes only metadata." }
  ],
  quiz: [
    { q: "Why is Spark faster than Hadoop MapReduce?", options: ["It uses more disk", "It keeps intermediate data in memory and pipelines stages", "It has more reducers", "It compresses everything"], answer: 1, explain: "Spark caches intermediate results in memory and uses a multi-stage DAG, while MapReduce writes to disk between every map and reduce." },
    { q: "Which is a WIDE transformation?", options: ["map", "filter", "groupByKey", "withColumn"], answer: 2, explain: "groupByKey requires a shuffle across the network; map/filter/withColumn are narrow." },
    { q: "What triggers actual computation in Spark?", options: ["A transformation", "An action", "Creating a DataFrame", "Defining a schema"], answer: 1, explain: "Transformations are lazy; an action (collect, count, write) triggers the DAG to execute." },
    { q: "reduceByKey is preferred over groupByKey because it...", options: ["Sorts the data", "Performs map-side (local) aggregation before the shuffle", "Uses less memory on the driver", "Avoids lazy evaluation"], answer: 1, explain: "reduceByKey combines values locally before shuffling, so far less data crosses the network." },
    { q: "How do you avoid shuffling a huge fact table when joining a tiny dimension?", options: ["repartition the fact table", "Broadcast the small dimension", "Use groupByKey", "Increase driver memory"], answer: 1, explain: "broadcast(dim) sends the small table to every executor for a broadcast hash join — no shuffle of the big table." },
    { q: "Which correctly describes coalesce?", options: ["Full shuffle to equal partitions", "Minimizes shuffle and only decreases partition count", "Only increases partitions", "Same as repartition"], answer: 1, explain: "coalesce merges existing partitions with minimal shuffle and can only reduce the count." },
    { q: "What provides RDD fault tolerance?", options: ["Replication factor", "Lineage graph (recompute lost partitions)", "Checkpointing only", "The driver's memory"], answer: 1, explain: "RDDs recompute lost partitions by replaying transformations recorded in the lineage graph." },
    { q: "The default read mode for corrupted records is...", options: ["FAILFAST", "DROPMALFORMED", "PERMISSIVE", "STRICT"], answer: 2, explain: "PERMISSIVE parses what it can, fills nulls, and puts the bad row in _corrupt_record." },
    { q: "Which component is the single point of failure?", options: ["Executor", "Cluster Manager", "Driver", "Worker node"], answer: 2, explain: "The driver builds the DAG and coordinates everything; if it dies, the application dies." },
    { q: "What does Catalyst do?", options: ["Manages cluster memory", "Optimizes the query plan (pushdown, pruning, reorder)", "Launches executors", "Handles checkpointing"], answer: 1, explain: "Catalyst is Spark SQL's query optimizer that produces an efficient physical plan." },
    { q: "In Structured Streaming, a watermark is used to...", options: ["Encrypt data", "Bound state by dropping data later than a threshold", "Speed up joins", "Cache results"], answer: 1, explain: "Watermarks let Spark drop state older than the allowed lateness, bounding memory for windowed aggregations." },
    { q: "cache() on a DataFrame is equivalent to...", options: ["persist(MEMORY_ONLY)", "persist(DISK_ONLY)", "persist(MEMORY_AND_DISK)", "checkpoint()"], answer: 2, explain: "For DataFrames, cache() defaults to MEMORY_AND_DISK (MEMORY_ONLY for RDDs)." },
    { q: "Which is TRUE about Datasets in PySpark?", options: ["They are the default in Python", "They don't exist in Python — Scala/Java only", "They replace DataFrames", "They have no schema"], answer: 1, explain: "The typed Dataset API is Scala/Java only; PySpark uses DataFrames." },
    { q: "A stage boundary in the DAG is created by...", options: ["A narrow transformation", "A shuffle / wide transformation", "An action", "Caching"], answer: 1, explain: "Wide transformations require a shuffle, which ends one stage and begins the next." },
    { q: "You should NOT use Spark when...", options: ["ETL over TBs of data", "Iterative ML training", "Low-latency single-record key lookups for a website", "Streaming aggregations"], answer: 2, explain: "For per-request single-record lookups a KV store/RDBMS is better; Spark's overhead suits large-scale batch/stream processing." }
  ],
  qa: [
    { level: "basic", q: "What is Apache Spark?", a: "A unified, open-source, in-memory distributed compute engine for batch and streaming data plus ML, with APIs in Scala/Java/Python/R and libraries Spark SQL, Structured Streaming, MLlib and GraphX." },
    { level: "basic", q: "What is an RDD?", a: "Resilient Distributed Dataset — an immutable, partitioned, fault-tolerant collection operated on in parallel. Fault tolerance comes from lineage (recompute lost partitions), not replication." },
    { level: "basic", q: "Transformation vs Action?", a: "Transformations are lazy and produce a new RDD/DataFrame (map, filter, join). Actions trigger execution and return a value or write output (collect, count, show, write)." },
    { level: "basic", q: "What is lazy evaluation and why does it matter?", a: "Spark defers computation until an action so it can build and optimize the entire DAG at once (predicate pushdown, column pruning), avoiding wasted work." },
    { level: "basic", q: "What is a DataFrame?", a: "A distributed collection organized into named columns — conceptually a table — with a schema and Catalyst optimizations. The best default in PySpark." },
    { level: "basic", q: "SparkContext vs SparkSession?", a: "SparkContext is the low-level cluster connection needed for RDDs. SparkSession (2.0+) is the unified entry point wrapping SparkContext/SQLContext/HiveContext and supports DataFrames. One SparkContext per JVM." },
    { level: "basic", q: "Driver vs Executor?", a: "The Driver is the master — builds the DAG, schedules tasks, gathers results (single point of failure). Executors are worker JVMs that run tasks against partitions and cache data." },
    { level: "basic", q: "What is Spark SQL?", a: "A module for structured data processing that lets you query DataFrames and external sources with SQL, all optimized by Catalyst." },
    { level: "intermediate", q: "Narrow vs wide transformations?", a: "Narrow (map, filter) keep a one-to-one partition dependency with no shuffle. Wide (groupByKey, join, distinct) require a shuffle and create stage boundaries. Prefer narrow; minimize shuffles." },
    { level: "intermediate", q: "reduceByKey vs groupByKey?", a: "reduceByKey performs map-side (local) aggregation before the shuffle so far less data crosses the network — always prefer it. groupByKey shuffles all pairs with no local combine." },
    { level: "intermediate", q: "repartition vs coalesce?", a: "repartition(n) does a full shuffle to n roughly-equal partitions (up or down). coalesce(n) avoids a full shuffle by merging partitions and can only reduce the count. Use coalesce before writing to cut small files." },
    { level: "intermediate", q: "cache vs persist?", a: "cache() = persist(MEMORY_AND_DISK) for DataFrames (MEMORY_ONLY for RDDs). persist(level) lets you choose storage levels. Both speed reuse; unpersist() to release." },
    { level: "intermediate", q: "DAG vs Lineage graph?", a: "The DAG is the physical plan of stages/tasks used to schedule execution. The lineage graph is the logical bottom-to-top dependency chain used to recompute lost partitions." },
    { level: "intermediate", q: "Broadcast variables vs accumulators?", a: "Broadcast variables cache a read-only value on every executor (e.g. a small lookup table). Accumulators are add-only shared variables (counters/sums) safely updated across tasks; only the driver reads them." },
    { level: "intermediate", q: "What are the corrupted-record read modes?", a: "PERMISSIVE (default: parse what it can, nulls for the rest, bad row in _corrupt_record), DROPMALFORMED (silently drop bad rows), FAILFAST (throw on the first bad row).", code: { lang: "python", src: "df = (spark.read.format('csv').option('header','true')\n      .schema(schema)\n      .option('badRecordsPath','/tmp/bad')\n      .load(path))" } },
    { level: "intermediate", q: "Managed vs external tables?", a: "Managed: Spark owns data + metadata; DROP deletes both. External: you own the data LOCATION; DROP deletes only metadata, data survives." },
    { level: "intermediate", q: "How do you clean data in PySpark?", a: "na.drop / na.fill / na.replace for nulls, dropDuplicates for de-dup, trim/lower to standardize text, cast to fix types, and route corrupted rows to a quarantine path.", code: { lang: "python", src: "df = (df.na.fill({'city':'Unknown'})\n        .dropDuplicates(['id'])\n        .withColumn('name', F.trim(F.lower('name')))\n        .withColumn('amt', F.col('amt').cast('double')))" } },
    { level: "advanced", q: "Explain Catalyst and Tungsten.", a: "Catalyst is the query optimizer (logical → optimized logical → physical plans with pushdown, pruning, join reorder). Tungsten is the execution engine: off-heap memory management, cache-aware processing, and whole-stage code generation for CPU efficiency." },
    { level: "advanced", q: "How does Spark choose a join strategy?", a: "If one side is under spark.sql.autoBroadcastJoinThreshold (10 MB default) it uses a broadcast hash join (no shuffle). Otherwise a sort-merge join (both sides shuffled + sorted). Force broadcast with broadcast(df)." },
    { level: "advanced", q: "How do you detect and fix data skew?", a: "Symptom: one/few tasks run far longer or spill. Fixes: broadcast the small side, enable AQE skew join (spark.sql.adaptive.skewJoin.enabled), or salt the hot key — add a random suffix to spread it, join on the salted key, then aggregate away the salt." },
    { level: "advanced", q: "What does AQE do?", a: "Adaptive Query Execution re-optimizes at runtime using real shuffle stats: coalesces shuffle partitions, converts sort-merge to broadcast joins when a side is small, and splits skewed partitions. On by default in Spark 3.2+." },
    { level: "advanced", q: "How do you tune Spark memory and avoid OOM/spills?", a: "Right-size executor memory/cores, set spark.sql.shuffle.partitions so each partition is ~100–200 MB, cache selectively and unpersist, use serialized storage under pressure, filter/project early, and prefer built-in functions over Python UDFs." },
    { level: "advanced", q: "Why avoid Python UDFs?", a: "They run row-by-row in a separate Python process, serialize across the JVM↔Python boundary, and are opaque to Catalyst (no pushdown/codegen). Prefer built-in functions; if needed use vectorized pandas_udf (Arrow-based)." },
    { level: "advanced", q: "Checkpointing vs caching?", a: "Caching keeps data in memory/disk but retains lineage (recomputable). Checkpointing writes data/state to reliable storage and truncates lineage — protecting against long lineage chains and enabling streaming recovery. Streaming requires a checkpointLocation." },
    { level: "advanced", q: "Partitioning vs bucketing on write?", a: "partitionBy creates a directory-per-value layout enabling partition pruning (good for low-cardinality filter columns like date). bucketBy hashes rows into a fixed number of buckets and can pre-sort, enabling shuffle-free joins/aggregations on the bucket key." },
    { level: "scenario", q: "collect() causes a driver OOM. What do you do?", a: "collect() pulls the whole dataset to the driver. Use take(n)/show() for inspection, write output to storage instead of collecting, or toLocalIterator() if you must iterate." },
    { level: "scenario", q: "A 2 TB fact joined to a 50 MB dimension shuffles heavily. Fix it?", a: "Wrap the small dimension in broadcast(dim) (or raise autoBroadcastJoinThreshold) so Spark uses a broadcast hash join and skips shuffling the 2 TB fact table." },
    { level: "scenario", q: "Parquet output has thousands of tiny files. Fix it?", a: "coalesce(n) (or repartition) before write to consolidate so each file is ~128 MB–1 GB, and only partitionBy low-cardinality columns to avoid directory explosion." },
    { level: "scenario", q: "Design a daily incremental load that never reprocesses history.", a: "Track a high-water mark (max timestamp/offset) from the last run, filter source on event_time > last_watermark (predicate pushdown), transform and append, then persist the new watermark. In streaming, checkpointing + Kafka offsets give this automatically." }
  ],
  scenarios: [
    {
      title: "Real-time fraud pipeline (Kafka → Spark → Delta, on Airflow)",
      problem: "Card transactions stream into Kafka; you must flag suspicious ones within seconds, enrich against a customer-risk dimension, tolerate late events and node failures, and land results for analysts.",
      solution: "Spark readStream from Kafka with a checkpointLocation (exactly-once). Parse JSON, withWatermark('event_time','10 min') to bound state, window aggregations detect velocity spikes. broadcast() the small risk dimension for a shuffle-free enrichment join, score, and writeStream to Delta in append mode. Airflow orchestrates the backfill DAG, monitors/restarts the stream, and compacts small Delta files nightly (OPTIMIZE).",
      stack: ["Kafka", "Spark", "Delta Lake", "Airflow"]
    },
    {
      title: "Batch ETL: Sqoop → HDFS → Spark → Hive",
      problem: "Nightly, pull incremental sales from an OLTP MySQL DB, clean and conform it, and publish partitioned tables for BI on Hive.",
      solution: "Sqoop (or Spark JDBC) extracts only rows newer than the last watermark into HDFS as Parquet. Spark cleans (na.fill, dropDuplicates, trims, casts) and routes corrupted rows to a quarantine path via badRecordsPath, conforms dimensions with broadcast joins, and writes partitionBy('sale_date').saveAsTable into the Hive metastore. Airflow schedules Sqoop → Spark → data-quality check → Hive refresh.",
      stack: ["Sqoop", "HDFS", "Spark", "Hive", "Airflow"]
    },
    {
      title: "Fixing a skewed join in marketing attribution",
      problem: "Joining clicks to a campaign dimension, but one mega-campaign holds 60% of clicks, so one task runs for hours while others finish in minutes.",
      solution: "Confirm skew in the Spark UI (one giant task, heavy spill). Enable AQE skew handling (spark.sql.adaptive.enabled + skewJoin.enabled). If still skewed, salt: add salt = floor(rand()*16) to the large side's key, cross-join the small side against explode(0..15) so every salted key matches, join on (campaign_id, salt), then drop salt — spreading load across 16 partitions.",
      stack: ["Spark", "AQE"]
    },
    {
      title: "Curated data lake: Bronze → Silver → Gold on S3",
      problem: "Raw semi-structured JSON/CSV lands in S3; downstream teams need clean, deduplicated, query-optimized tables.",
      solution: "Bronze: ingest raw with PERMISSIVE mode capturing _corrupt_record; append to Delta. Silver: enforce a StructType schema, na.fill/na.drop, dropDuplicates on business keys, standardize casing/dates, quarantine bad rows, partitionBy a date column. Gold: business aggregates + conformed dimensions via broadcast joins, coalesce to right-size files, expose as Glue/Hive tables. Tune shuffle partitions, enable AQE, cache reused Silver data.",
      stack: ["Spark", "Delta Lake", "S3", "AWS Glue", "Airflow"]
    }
  ]
});
