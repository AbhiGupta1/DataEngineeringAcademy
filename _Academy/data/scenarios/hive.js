window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "hive",
    level: "beginner",
    title: "External vs managed for a shared landing zone",
    problem: "Sqoop drops raw daily CSV extracts into <code>/data/landing/orders/</code> on HDFS. Spark and a Python QA job also read that directory. A teammate wants to model it in Hive and asks: managed or external table, and why does it matter here?",
    solution: "Use an <b>EXTERNAL</b> table with an explicit <code>LOCATION '/data/landing/orders'</code>. Because other tools (Sqoop writing, Spark and QA reading) share those files, Hive must own <i>metadata only</i>. A managed table would move the files under <code>/user/hive/warehouse</code> and, critically, a <code>DROP TABLE</code> would delete the shared data out from under Spark and Sqoop. The rule: <b>if any other system touches the files, go external</b> so a dropped schema never destroys data. Reserve managed tables for data whose full lifecycle Hive owns (e.g. curated ORC outputs).",
    stack: ["Hive", "HDFS", "Sqoop"]
  },
  {
    topic: "hive",
    level: "beginner",
    title: "Why the monthly report scans the whole table",
    problem: "A 3-year <code>events</code> table (billions of rows) has no partitions. Every <code>WHERE event_date BETWEEN '2026-06-01' AND '2026-06-30'</code> query reads all 3 years off HDFS and takes 40 minutes. What is the core fix and what is the concept behind it?",
    solution: "Add <b>partitioning</b> on the date so each day/month becomes its own HDFS subdirectory (<code>.../event_date=2026-06-01/</code>). A <code>WHERE</code> on the partition column then triggers <b>partition pruning</b> — Hive only lists and scans the matching directories instead of the whole table. You can't partition a table in place: create a new <code>PARTITIONED BY (event_date)</code> table and <code>INSERT OVERWRITE ... PARTITION(event_date) SELECT ...</code> from the old one (with dynamic partitioning on). Gotcha: don't over-partition (e.g. by a high-cardinality user_id) — thousands of tiny directories crush the metastore and NameNode.",
    stack: ["Hive", "HDFS"]
  },
  {
    topic: "hive",
    level: "beginner",
    title: "Loading a .txt file into an ORC table",
    problem: "You have a raw pipe-delimited <code>visits.txt</code> and need the data in an ORC-backed table for fast columnar analytics. You try <code>LOAD DATA INPATH 'visits.txt' INTO TABLE visits_orc</code> and later queries return garbage. Why, and what's the correct path?",
    solution: "<code>LOAD DATA</code> only <b>copies bytes</b> — it never transcodes text into the ORC binary columnar format, so an ORC table now holds raw text it can't decode. You must go through a staging step: load the text into a <code>STORED AS TEXTFILE</code> table, then let a query engine rewrite it: <code>INSERT INTO visits_orc SELECT * FROM visits_txt</code>. The <code>INSERT</code> runs a Tez/MR job that actually encodes rows into ORC stripes with compression and indexes. Same principle applies to Parquet and to bucketed tables — a real job must materialize the format, a plain file copy cannot.",
    stack: ["Hive", "ORC", "HDFS"]
  },
  {
    topic: "hive",
    level: "beginner",
    title: "ORDER BY blows up on a billion rows",
    problem: "An analyst runs <code>SELECT * FROM events ORDER BY ts</code> over a billion rows to 'sort the data'. The job crawls, funnels through a single reducer, and eventually fails with an OOM. They just want data grouped sensibly per output file. What do you tell them?",
    solution: "<code>ORDER BY</code> guarantees a <b>total order</b>, which forces every row through <b>one reducer</b> — a hard bottleneck and OOM risk at scale. If they only need order <i>within</i> each output file (the common case for downstream processing), use <code>SORT BY ts</code>, which sorts per-reducer and scales horizontally. To also control which rows land in which reducer, use <code>DISTRIBUTE BY key SORT BY ts</code> (or the shorthand <code>CLUSTER BY</code> when the distribute and sort columns match). Reserve true <code>ORDER BY</code> for small result sets, and always pair it with a <code>LIMIT</code>.",
    stack: ["Hive"]
  },
  {
    topic: "hive",
    level: "beginner",
    title: "Manually copied partition folder is invisible",
    problem: "You used <code>hdfs dfs -cp</code> to drop a new day of data into <code>.../sales/dt=2026-07-01/</code>, matching the existing partition layout exactly. But <code>SELECT ... WHERE dt='2026-07-01'</code> returns zero rows even though the files are clearly there. Why?",
    solution: "Hive reads partitions from the <b>metastore</b>, not by re-scanning HDFS at query time. Copying a directory into place doesn't register it, so Hive has no metadata pointing at <code>dt=2026-07-01</code>. Fix it with <code>MSCK REPAIR TABLE sales</code> (bulk-syncs the metastore with existing directories) or, for a single known partition, <code>ALTER TABLE sales ADD PARTITION (dt='2026-07-01') LOCATION '.../dt=2026-07-01'</code>. Note <code>MSCK REPAIR</code> only <b>adds</b> — it won't remove metadata for deleted folders (use <code>MSCK REPAIR ... DROP PARTITIONS</code> for that). This is exactly why Spark/Sqoop-written partitions need a repair step to become queryable.",
    stack: ["Hive", "HDFS", "Spark"]
  },
  {
    topic: "hive",
    level: "beginner",
    title: "ORC or Parquet for a new Spark-shared table?",
    problem: "You're creating a curated fact table in Hive that Spark jobs will also read heavily. Someone defaults to TextFile 'because it's simple'. You want columnar. How do you choose between ORC and Parquet here, and what do you avoid?",
    solution: "Both ORC and Parquet are <b>columnar</b> with compression, predicate push-down, and column pruning — a huge win over TextFile for analytical scans. Choose by ecosystem: <b>ORC</b> is the native choice inside Hive (only format with full ACID + vectorization there, best min/max stripe indexes); <b>Parquet</b> is the safer pick when Spark/Impala/other engines are primary consumers and you use nested/complex types, since Parquet vectorizes well under Spark and has the broadest cross-engine support. Since Spark reads this table heavily, <b>Parquet</b> is the pragmatic default. Avoid TextFile for any table scanned repeatedly — no push-down, no column pruning, bloated I/O.",
    stack: ["Hive", "ORC", "Parquet", "Spark"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "hive",
    level: "intermediate",
    title: "Sqoop → partitioned ORC warehouse, raw kept separate",
    problem: "Nightly you must land MySQL OLTP transactions into a Hive warehouse partitioned by day, but keep the raw landing data separate from the curated table so re-processing is possible. Design the two-layer pipeline and the settings that make downstream reporting cheap.",
    solution: "Sqoop imports into a <b>managed text staging table</b> <code>raw.transactions</code> (immutable landing, so you can replay). Then build a curated <code>PARTITIONED BY (dt) STORED AS ORC</code> table and populate it with dynamic partitioning: <code>SET hive.exec.dynamic.partition.mode=nonstrict; INSERT OVERWRITE ... PARTITION(dt) SELECT ..., txn_date AS dt</code>. Enable <code>hive.execution.engine=tez</code>, <code>hive.vectorized.execution.enabled=true</code>, and <code>hive.cbo.enable=true</code> so partition pruning + ORC predicate push-down + vectorized scans keep BI queries fast. Gotcha: put the partition column <b>last</b> in the dynamic-partition SELECT, and run <code>ANALYZE TABLE ... COMPUTE STATISTICS</code> so CBO has stats.",
    stack: ["Sqoop", "Hive", "HDFS", "Tez", "ORC"]
  },
  {
    topic: "hive",
    level: "intermediate",
    title: "Kafka clickstream landed for Hive BI without Hive streaming",
    problem: "Clickstream events flow through Kafka and must become queryable in Hive for daily BI. Hive itself shouldn't do streaming. How do you bridge the real-time source to a batch/serving warehouse, and how do fresh partitions become visible?",
    solution: "Use <b>Spark Structured Streaming</b> to consume Kafka and write micro-batches as Parquet under an <b>external</b> Hive table location partitioned by <code>event_date</code>. Hive stays the batch/serving layer; Spark owns the ingest path. After a partition's files are written, register it — either <code>ALTER TABLE ADD PARTITION</code> per new date (cheaper than a full <code>MSCK REPAIR</code> on a wide table) or a scheduled repair. Watch the <b>small-files problem</b>: streaming produces many tiny files, so run a periodic compaction job (<code>INSERT OVERWRITE</code> the partition to coalesce) to protect scan performance and the NameNode.",
    stack: ["Kafka", "Spark", "Hive", "Parquet", "HDFS"]
  },
  {
    topic: "hive",
    level: "intermediate",
    title: "SCD Type-1 customer dimension with ACID MERGE",
    problem: "You maintain a customer dimension that must always reflect the latest address (overwrite changed values, insert new customers) from a daily delta. You want correct upsert semantics in Hive, not a full table rebuild. How do you build it and keep it healthy?",
    solution: "Make the target ORC + bucketed + <code>TBLPROPERTIES('transactional'='true')</code> so it supports ACID. Land the daily delta in a staging table, then run a single <code>MERGE INTO customer_tgt t USING customer_stg s ON t.id=s.id WHEN MATCHED AND t.address&lt;&gt;s.address THEN UPDATE SET t.address=s.address WHEN NOT MATCHED THEN INSERT VALUES(...)</code>. Orchestrate with Airflow. The maintenance gotcha: every MERGE writes <b>delta files</b>; without <b>compaction</b> read amplification and small-file count explode. Schedule (or enable auto) minor/major compaction, and remember external tables and <code>LOAD</code> can't be transactional — only <code>INSERT</code>/<code>MERGE</code> into a managed ACID table.",
    stack: ["Hive", "Airflow", "ORC", "HDFS"]
  },
  {
    topic: "hive",
    level: "intermediate",
    title: "HBase point lookups + Hive analytics on one dataset",
    problem: "The product needs both sub-100ms point lookups (customer profile by key from a web app) and heavy SQL analytics (joins over months of behavior) on essentially the same customer data. One store can't do both well. How do you architect it?",
    solution: "Split by access pattern. Keep the <b>serving copy in HBase</b> for fast random key lookups (the app hits HBase directly). Expose that same data to analytics via a Hive <b>external table over the Hive-HBase StorageHandler</b>, but only join it against large ORC/Parquet fact tables when you need the profile attributes in a report. Do <b>not</b> run big scans directly through the HBase handler — full scans over HBase are slow and pressure the region servers; instead snapshot/export cold data to ORC for the heavy OLAP joins. Net: HBase serves OLTP-style reads, Hive serves OLAP, and the StorageHandler is a bridge for occasional enrichment, not a scan path.",
    stack: ["HBase", "Hive", "ORC", "HDFS"]
  },
  {
    topic: "hive",
    level: "intermediate",
    title: "Consolidating millions of tiny CSV files",
    problem: "An upstream system drops ~2 million tiny CSV files (a few KB each) per day into HDFS. Hive queries over them are painfully slow and the NameNode is under memory pressure. What's happening and how do you fix ingest?",
    solution: "This is the classic <b>small-files problem</b>: each file is a block/inode consuming NameNode heap, and each becomes at least one map task, so job overhead dwarfs actual work. Load the raw files into a staging external table, then <code>INSERT OVERWRITE</code> into a target table <code>STORED AS ORC</code> (or Parquet) — the job coalesces millions of files into a handful of large, splittable, compressed files. Tune <code>hive.merge.mapfiles</code>/<code>hive.merge.tezfiles=true</code> and <code>hive.merge.size.per.task</code> to control output file size (~128MB–256MB). Longer term, push the fix upstream (batch the writes) or land via Spark with <code>coalesce</code>. Columnar output also unlocks push-down for downstream queries.",
    stack: ["Hive", "HDFS", "ORC", "Spark"]
  },
  {
    topic: "hive",
    level: "intermediate",
    title: "Dimension join: broadcast or shuffle?",
    problem: "A 2TB fact table joins a 40MB country dimension. The default reduce-side join shuffles both sides across the network and the stage is slow. You have three options: reduce-side join, MAPJOIN, or bucketing both tables. Which and why?",
    solution: "Use a <b>map-side (broadcast) join</b>: the 40MB dimension easily fits in mapper memory, so Hive loads it into a hash table and joins in the map phase — <b>no shuffle of the 2TB side</b>. Enable <code>hive.auto.convert.join=true</code> and set <code>hive.auto.convert.join.noconditionaltask.size</code> above 40MB so the optimizer auto-converts it (or hint <code>/*+ MAPJOIN(country) */</code>). Reduce-side join is wasteful here — no reason to shuffle 2TB for a tiny dimension. Bucketing both tables is overkill and pointless when one side is broadcast-small; save bucketing/SMB for <b>large-to-large</b> joins where neither side fits in memory. Gotcha: if the 'small' table grows past the threshold, the broadcast silently reverts to a shuffle join — watch it.",
    stack: ["Hive", "Tez", "HDFS"]
  },
  {
    topic: "hive",
    level: "intermediate",
    title: "Airflow-orchestrated daily Hive ETL with dependencies",
    problem: "You must run a daily Hive ETL: (1) Sqoop pulls from MySQL, (2) Hive builds partitioned ORC staging, (3) Hive aggregates into a mart, (4) a downstream Spark job reads the mart. It must be idempotent and not double-count on reruns. How do you orchestrate and guarantee idempotency?",
    solution: "Model it as an Airflow DAG with explicit task dependencies (Sqoop &gt;&gt; stage &gt;&gt; mart &gt;&gt; sensor for Spark) and pass the logical date so every task is scoped to one partition. Idempotency comes from <code>INSERT OVERWRITE TABLE ... PARTITION(dt='{{ ds }}')</code> — overwriting the target partition means a rerun replaces, never appends, so no double-counting. Use partition-based <b>sensors</b> (or <code>NamedHivePartitionSensor</code>) so the mart step waits until staging's partition exists, and the Spark step waits on the mart partition. Gotcha: avoid <code>INSERT INTO</code> in retryable tasks (it appends and duplicates on rerun); keep Sqoop landing immutable so a partial failure can be safely replayed.",
    stack: ["Airflow", "Sqoop", "Hive", "Spark", "ORC"]
  },
  {
    topic: "hive",
    level: "intermediate",
    title: "Parsing irregular log lines with the right SerDe",
    problem: "Access logs arrive as one line each, with fields separated by a mix of commas, colons, and a pipe — not a single clean delimiter. A standard <code>FIELDS TERMINATED BY ','</code> table mangles every row. How do you make Hive read these correctly without pre-processing the files?",
    solution: "Decouple <b>file format</b> from <b>field parsing</b> using a SerDe. Keep the files as TextFile but attach <code>org.apache.hadoop.hive.serde2.RegexSerDe</code> with an <code>input.regex</code> capturing each field as a group, e.g. <code>'^(.*?),(.*?):(.*?)\\|(.*?)$'</code>. Each capture group maps positionally to a column, so no ETL rewrite is needed. For well-formed JSON logs, prefer the JsonSerDe instead; for standard CSV with quoted fields, OpenCSVSerde. Gotcha: RegexSerDe is read-only-ish and can be slow on huge volumes, and a mismatched row silently yields NULLs — once parsed, <code>INSERT</code> into an ORC table so downstream queries don't re-run the regex on every scan.",
    stack: ["Hive", "HDFS"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "hive",
    level: "advanced",
    title: "One reducer runs for hours: diagnosing join skew",
    problem: "A Tez join over 5TB finishes 999 of 1000 reduce tasks in minutes, but one reducer runs for 3 hours and sometimes OOMs. The join key is <code>user_id</code>, and a null/guest sentinel <code>user_id=0</code> accounts for 40% of rows. Walk from symptom to root cause to fix.",
    solution: "The symptom — one straggler reducer — is textbook <b>data skew</b>: hash partitioning sends all <code>user_id=0</code> rows to a single reducer, so it processes 40% of the data alone. Confirm by sampling key frequencies (<code>GROUP BY user_id ORDER BY count DESC</code>). Fixes, in order: (1) enable <b>skew join</b> — <code>hive.optimize.skewjoin=true</code> with <code>hive.skewjoin.key</code> — which splits hot keys into a separate map-join, (2) filter/route the sentinel: handle <code>user_id=0</code> in a separate branch and UNION it back, or (3) <b>salt</b> the hot key (append a random 0..N suffix on both sides to spread it across reducers, then strip it). Prefer skew-join or filtering the known sentinel; salting is the general fallback when the hot keys aren't known ahead of time.",
    stack: ["Hive", "Tez", "HDFS"]
  },
  {
    topic: "hive",
    level: "advanced",
    title: "Large-to-large join: engineering an SMB join",
    problem: "Two 3TB tables (orders and shipments) join on <code>order_id</code>. Neither fits in memory so broadcast is out, and the reduce-side shuffle moves 6TB across the network every run — the dominant cost. You control both tables' physical layout. How do you eliminate the shuffle?",
    solution: "Pre-arrange both tables for a <b>Sort-Merge-Bucket (SMB) join</b>. Bucket both on the join key with the <b>same bucket count</b> and sort each bucket by that key: <code>CLUSTERED BY (order_id) SORTED BY (order_id) INTO 1024 BUCKETS</code>. Then each mapper reads the matching bucket from each side and does a streaming merge-sort join <b>entirely in the map phase — no shuffle</b>. Enable <code>hive.optimize.bucketmapjoin=true</code>, <code>hive.optimize.bucketmapjoin.sortedmerge=true</code>, and <code>hive.auto.convert.sortmerge.join=true</code>. The cost is up front: you pay a one-time bucketed+sorted rewrite (and must maintain that layout on every load, using <code>INSERT</code> not <code>LOAD</code>). Worth it when this join runs repeatedly; not worth it for a one-off.",
    stack: ["Hive", "Tez", "ORC", "HDFS"]
  },
  {
    topic: "hive",
    level: "advanced",
    title: "ACID table read amplification from uncompacted deltas",
    problem: "A transactional ORC dimension gets thousands of tiny MERGE upserts per hour from an Airflow micro-batch. Over a week, read latency on the table triples and the directory fills with <code>delta_*</code> and <code>delete_delta_*</code> folders. What's the root cause and how do you stabilize it?",
    solution: "Each write to an ACID table creates new <b>delta</b> (and delete-delta) files; readers must <b>merge base + all deltas</b> at query time, so latency grows with the number of uncompacted deltas — classic read amplification. The fix is <b>compaction</b>: <b>minor</b> compaction rewrites many deltas into fewer, <b>major</b> compaction merges deltas into a new base (applying deletes). Ensure the compactor is running — <code>hive.compactor.initiator.on=true</code>, enough <code>hive.compactor.worker.threads</code> — and tune thresholds (<code>hive.compactor.delta.num.threshold</code>) so it triggers before deltas pile up. Deeper fix: reduce write frequency by batching the micro-batches (e.g. accumulate 15 min of deltas and MERGE once) rather than per-event. Also verify the metastore's compaction queue isn't stuck (a failed worker silently stops compaction).",
    stack: ["Hive", "ORC", "Airflow", "HDFS"]
  },
  {
    topic: "hive",
    level: "advanced",
    title: "Dynamic partition insert explodes into millions of files",
    problem: "A dynamic-partition <code>INSERT OVERWRITE ... PARTITION(country, dt)</code> over a year of global data either fails with 'exceeded max dynamic partitions' or, when limits are raised, produces millions of tiny files and hammers the NameNode. Diagnose and fix without abandoning partitioning.",
    solution: "Two coupled problems. First, each reducer can emit a file per partition it sees, so if rows for every (country, dt) are scattered across all reducers you get partitions × reducers files. Fix by <b>DISTRIBUTE BY the partition columns</b> (<code>INSERT ... SELECT ... DISTRIBUTE BY country, dt</code>) so each reducer owns whole partitions and writes one file each — the single most important trick. Second, the limit guards (<code>hive.exec.max.dynamic.partitions</code>, <code>...pernode</code>) exist to stop runaway cardinality; raise them deliberately, don't blindly max them. Reconsider the partition grain — <code>dt</code> alone (with country as a bucketed or regular column) may be enough; partitioning on a high-cardinality column creates directory sprawl. Add <code>hive.merge.tezfiles=true</code> to coalesce residual small files.",
    stack: ["Hive", "Tez", "HDFS", "ORC"]
  },
  {
    topic: "hive",
    level: "advanced",
    title: "Wrong join order and stale stats blow up a query plan",
    problem: "A 5-table star-schema query suddenly runs 6x slower after a data reload, with a huge intermediate shuffle. <code>EXPLAIN</code> shows Hive joining two large fact-ish tables first and broadcasting the wrong side. Nothing in the SQL changed. What likely happened and how do you fix it?",
    solution: "The <b>CBO (Calcite) is optimizing on stale or missing statistics</b>. After a reload, row counts and column NDVs the optimizer relied on are wrong, so it mis-estimates cardinalities, picks a bad <b>join order</b>, and broadcasts a table that's no longer small — producing a giant intermediate. Fix: recompute stats — <code>ANALYZE TABLE t COMPUTE STATISTICS</code> and <code>... FOR COLUMNS</code> for every join/filter column — and confirm <code>hive.cbo.enable=true</code> and <code>hive.stats.autogather=true</code>. Re-check <code>EXPLAIN</code>; the plan should reorder to join the most selective tables first and broadcast the genuinely small dimensions. As a guardrail, refresh stats as the last step of any pipeline that rewrites a table, and pin the broadcast threshold (<code>...noconditionaltask.size</code>) so a mis-estimate doesn't try to broadcast a huge table.",
    stack: ["Hive", "Tez", "ORC"]
  },
  {
    topic: "hive",
    level: "advanced",
    title: "Sub-second BI dashboards on a Hive warehouse",
    problem: "A BI team needs sub-second, high-concurrency dashboard queries over a curated multi-TB Hive warehouse. Plain Tez batch queries take 10–30s — unacceptable for interactive dashboards. Cost matters: you can't spin up a separate MPP warehouse per team. What Hive-native options do you weigh, and what are the tradeoffs?",
    solution: "Move from batch Tez to <b>Hive LLAP (Live Long And Process)</b>: persistent daemons that hold hot data in an in-memory columnar cache and keep JIT-compiled operators warm, giving sub-second responses with high concurrency. Preconditions matter: data should be <b>ORC</b> (LLAP's cache and vectorization are ORC-optimized), stats current for CBO, and hot tables sized to fit cache. Tradeoffs: LLAP daemons hold cluster resources <b>always-on</b> (cost vs latency), and the working set must fit cache or you fall back to slower reads. Complementary levers: pre-aggregate into small mart tables (less data to scan), enable result caching, and consider materialized views for repeated rollups. If dashboards need true single-digit-ms and thousands of QPS, that's beyond Hive's sweet spot — serve those from a speed layer (e.g. a KV/OLAP store), keeping Hive/LLAP for the flexible ad-hoc slice-and-dice.",
    stack: ["Hive", "Tez", "ORC", "HDFS"]
  }
);
