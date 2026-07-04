window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "mapreduce",
    level: "beginner",
    title: "WordCount that runs too slow on tiny files",
    problem: "You have 50,000 log files, each ~2 MB, on HDFS with a 128 MB block size. Your WordCount job spawns ~50,000 map tasks and each finishes in under 5 seconds, yet the whole job crawls and the ResourceManager UI is swamped with task churn. What is happening and what is the fix?",
    solution: "One map task is created per input <b>split</b>, and by default each small file becomes at least one split — so 50,000 tiny files means 50,000 mappers, each dominated by JVM startup/scheduling overhead rather than real work. The rule of thumb: if tasks run under ~30-40s, your splits are too small. Use <code>CombineFileInputFormat</code> (or pre-compact files into larger ones) so one mapper processes many small files up to a target split size (e.g. 128-256 MB). This is the classic <b>small files problem</b> — it also strains the NameNode, which holds one metadata object per file/block in memory.",
    stack: ["MapReduce", "HDFS"]
  },
  {
    topic: "mapreduce",
    level: "beginner",
    title: "Adding a combiner to WordCount",
    problem: "Your WordCount mapper emits (word, 1) for every word in a 500 GB corpus. The shuffle phase moves an enormous number of tiny records across the network and the job is network-bound. You want to cut shuffle volume without changing the result. What do you add, and why is it safe here?",
    solution: "Add a <b>combiner</b> — a local mini-reduce that runs on each mapper's output before shuffle, summing the 1s per word into partial counts so the mapper emits (word, N) instead of thousands of (word, 1) pairs. It is safe because sum is <b>commutative and associative</b>, so partial aggregation gives the same final answer. For WordCount the reducer class itself can be reused as the combiner. Caveat: the combiner may run zero, one, or many times and its I/O types must match the mapper's output types — never rely on it for correctness, only for optimization.",
    stack: ["MapReduce"]
  },
  {
    topic: "mapreduce",
    level: "beginner",
    title: "Choosing the number of reducers",
    problem: "A colleague hardcodes <code>mapreduce.job.reduces=1</code> on a 2 TB aggregation 'to keep the output in one file.' The single reducer runs for hours while the rest of the cluster sits idle. Then someone else sets it to 2,000 and the job produces thousands of tiny files. How do you reason about the right number?",
    solution: "The reducer count sets parallelism of the reduce phase, so 1 reducer serializes all post-shuffle work onto one node — a guaranteed bottleneck. Set it roughly to the number of available reduce slots (or a small multiple), balancing parallelism against per-reducer overhead and output file count. If you truly need a single output file, keep multiple reducers and merge afterward with <code>hadoop fs -getmerge</code> rather than throttling the job. Too many reducers wastes scheduling overhead and creates the small-files problem downstream; aim for each reducer handling a substantial, roughly equal chunk of data.",
    stack: ["MapReduce", "HDFS"]
  },
  {
    topic: "mapreduce",
    level: "beginner",
    title: "A record split across two HDFS blocks",
    problem: "A single JSON log line is 300 bytes but happens to straddle the boundary between block 4 and block 5 of a large file. A teammate worries the line will be 'cut in half' and processed twice or corrupted. Reassure them by explaining exactly how MapReduce handles this.",
    solution: "MapReduce never operates on physical <b>blocks</b>; it operates on logical <b>splits</b>, and the <code>RecordReader</code> handles boundaries so every record is processed by exactly one mapper. The reader for the split ending at the block-4 boundary keeps reading <i>past</i> the boundary to finish the last partial line; the reader for the next split <i>skips</i> its first partial line and starts at the next full record. So the straddling line is read exactly once, by the first mapper, uncorrupted. A block is a physical 128 MB chunk on disk; a split is a logical (file, offset, length) pointer that contains no data.",
    stack: ["MapReduce", "HDFS"]
  },
  {
    topic: "mapreduce",
    level: "beginner",
    title: "Why average can't use the plain reducer as a combiner",
    problem: "You compute the average response time per API endpoint. You reuse your averaging reducer as the combiner to cut shuffle, exactly like WordCount does. The final numbers come out subtly wrong. Why, and how do you fix it while still combining?",
    solution: "Average is <b>not associative</b>: avg(avg(1,2), 3) ≠ avg(1,2,3). When the combiner averages a mapper's partial values and the reducer averages those averages, you get the mean of means, not the true mean. The fix is to make the operation associative by emitting a <b>(sum, count)</b> pair instead of a single average: the combiner adds up partial sums and counts, and only the reducer performs the final division sum/count. This is the general pattern — decompose a non-associative metric into associative components so a combiner can safely pre-aggregate.",
    stack: ["MapReduce"]
  },
  {
    topic: "mapreduce",
    level: "beginner",
    title: "Map-only ETL to reshape files",
    problem: "You need to convert 4 TB of raw CSV logs into cleaned, projected TSV on HDFS — no grouping or aggregation, just per-record parsing and filtering. Your first job sets a reducer to 'pass the data through.' Is that necessary, and what is the better configuration?",
    solution: "No reducer is needed. When the work is purely per-record (parse, filter, project, format-convert) with no cross-record aggregation, set <code>mapreduce.job.reduces=0</code> to run a <b>map-only job</b>. This skips the entire shuffle and sort phase — the most expensive part of MapReduce — and writes mapper output straight to HDFS as <code>part-m-nnnnn</code> files. Adding an identity reducer would force a pointless network shuffle and sort of 4 TB. Map-only jobs are the right shape for ETL, format conversion, and tools like Sqoop imports.",
    stack: ["MapReduce", "HDFS"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "mapreduce",
    level: "intermediate",
    title: "Nightly log aggregation: Kafka → HDFS → MapReduce → Hive",
    problem: "Web clickstream lands in Kafka. Analysts need daily per-URL hit counts queryable in Hive the next morning, and the pipeline must be idempotent so a re-run of a failed day doesn't double-count. Design the pipeline and its scheduling.",
    solution: "A Kafka→HDFS sink (Kafka Connect / Flume) writes raw JSON to <code>/raw/dt=YYYY-MM-DD/</code>. A MapReduce job parses each line (map emits (url,1)), a <b>combiner</b> pre-sums per mapper, and the reducer writes (url,count) to <code>/agg/dt=.../part-r-*</code>. Expose the folder to Hive with <code>ALTER TABLE ... ADD PARTITION</code> for SQL access. Airflow schedules it daily with a sensor on the raw partition. Idempotency comes from writing to a <b>date-partitioned</b> output path and overwriting that partition on re-run — never appending — so replaying a day fully replaces its data rather than adding to it.",
    stack: ["Kafka", "HDFS", "MapReduce", "Hive", "Airflow"]
  },
  {
    topic: "mapreduce",
    level: "intermediate",
    title: "Map-side broadcast join for enrichment",
    problem: "You enrich a 2 TB fact table of transactions with a 50 MB currency-dimension table on currency_code. A reduce-side join works but shuffles both sides and is slow. The dimension changes daily. What join do you choose and how do you wire it?",
    solution: "Use a <b>map-side (broadcast) join</b>: ship the 50 MB dimension to every node via the <b>distributed cache</b> (<code>job.addCacheFile</code>), load it into a hash map in each mapper's <code>setup()</code>, and enrich fact rows in-place — <b>no shuffle at all</b>. This wins whenever one side fits comfortably in mapper heap. Because the dimension changes daily, regenerate/attach the current day's file each run rather than caching a stale copy. Guard memory: 50 MB is safe, but a broadcast side approaching hundreds of MB per mapper JVM risks OOM, at which point reduce-side or a bucketed join becomes safer.",
    stack: ["MapReduce", "HDFS", "Hive"]
  },
  {
    topic: "mapreduce",
    level: "intermediate",
    title: "Reduce-side join of two huge tables",
    problem: "Join a 3 TB orders file with a 1 TB customers file on customer_id — both far too big to broadcast. You also want each customer's record to arrive at the reducer before its orders so you can join in a single streaming pass without buffering all orders in memory. How?",
    solution: "Both mappers emit <code>(customer_id, taggedRecord)</code> where a tag marks 'customer' vs 'order'. The default <b>HashPartitioner</b> already routes all records for a customer_id to one reducer. To guarantee the customer row arrives first, use a <b>secondary sort</b>: build a composite key (customer_id, tag) with the customer tag sorting lowest, partition and group by customer_id only via a custom <code>GroupingComparator</code>, and sort by the composite key. The reducer then reads the single customer row first, buffers only that, and streams orders against it — bounded memory even for customers with millions of orders.",
    stack: ["MapReduce", "HDFS"]
  },
  {
    topic: "mapreduce",
    level: "intermediate",
    title: "RDBMS ingest then heavy aggregation: Sqoop → MapReduce",
    problem: "Compute yearly interest across every account in a 400 GB Oracle warehouse table, then total it per branch. The DBA warns that a naive parallel import will hammer the primary database during business hours. Design the ingest + aggregation and protect the source.",
    solution: "<b>Sqoop</b> imports the accounts table to HDFS and itself runs as a <b>map-only</b> MR job, parallelised by <code>--split-by</code> on an indexed, evenly-distributed column (a skewed split column overloads one mapper). Limit <code>-m</code> (mapper count) and schedule the import off-peak, or point Sqoop at a read replica to shield the primary. Then a MapReduce job computes interest: map emits (branch_id, interest), a <b>combiner</b> pre-sums, the reducer totals per branch. This is the canonical 'one big immutable aggregation over a huge dataset' shape where batch MR still shines.",
    stack: ["Sqoop", "MapReduce", "HDFS", "Oracle"]
  },
  {
    topic: "mapreduce",
    level: "intermediate",
    title: "Total order across reducers with a custom partitioner",
    problem: "You must produce a single globally sorted output of 1 TB of numeric sensor readings across 20 reducers. MapReduce sorts keys <i>within</i> each reducer, but the default HashPartitioner scatters keys randomly, so concatenating the 20 part files is not globally sorted. How do you get a total order?",
    solution: "Replace the hash partitioner with a <b>range partitioner</b> that maps key ranges to reducers in order — reducer 0 gets the lowest range, reducer 19 the highest — so simply concatenating <code>part-r-00000..00019</code> yields a globally sorted result. Hadoop ships <code>TotalOrderPartitioner</code> for exactly this, fed by <code>InputSampler</code>, which samples the input to pick range boundaries that balance load. The gotcha is <b>skew</b>: naive equal-width ranges overload the reducer holding a dense region, so sampling to pick boundaries that equalize <i>counts</i> (not value width) is essential.",
    stack: ["MapReduce", "HDFS"]
  },
  {
    topic: "mapreduce",
    level: "intermediate",
    title: "Chaining dependent MapReduce jobs",
    problem: "Your analytics pipeline is three stages: (1) sessionize raw events, (2) aggregate per-session metrics, (3) rank sessions. Each stage is a separate MR job and stage 3 needs stage 2's output which needs stage 1's. A cron that just runs them in sequence sometimes launches stage 2 before stage 1's output is complete. How do you orchestrate this correctly?",
    solution: "Feed each stage's output path as the next stage's input, and enforce ordering with real dependencies rather than sleeps. Use Hadoop's <code>JobControl</code>: add the three jobs and declare <code>job2.addDependingJob(job1)</code>, <code>job3.addDependingJob(job2)</code>, then <code>jc.run()</code> — a stage only starts once its dependency succeeds. In a modern stack, <b>Airflow</b> (or Oozie) models this as a DAG with explicit task dependencies and retries, which is more observable. Remember to clean up intermediate HDFS data between stages (<code>FileSystem.delete(path,true)</code>) so reruns don't hit 'output directory already exists'.",
    stack: ["MapReduce", "HDFS", "Airflow"]
  },
  {
    topic: "mapreduce",
    level: "intermediate",
    title: "Compressing intermediate and final output",
    problem: "A 6 TB job is shuffle-bound: mappers spill huge amounts of intermediate data to disk and across the network, and the final HDFS output also eats storage. You can't reduce the record count. What compression choices do you make for intermediate vs final data, and what is the tradeoff?",
    solution: "Enable <b>intermediate map-output compression</b> (<code>mapreduce.map.output.compress=true</code>) with a <b>fast, low-CPU codec like Snappy or LZ4</b> — the goal is to shrink shuffle bytes, and a light codec pays for itself in reduced I/O without stalling mappers. For <b>final output</b>, weigh access patterns: Snappy for downstream jobs that value speed, or a <b>splittable</b> codec so future MR/Hive jobs can parallelize reads (plain Gzip is <b>not splittable</b>, forcing one mapper per file; use bzip2 or Snappy-in-a-container like Parquet/ORC/Avro). The gotcha is choosing a non-splittable codec for large final files and crippling downstream parallelism.",
    stack: ["MapReduce", "HDFS", "Hive"]
  },
  {
    topic: "mapreduce",
    level: "intermediate",
    title: "Counters for data-quality validation",
    problem: "A nightly MR job parses vendor feeds where some lines are malformed. Silently skipping bad lines hides a growing quality problem, but failing the whole job on one bad line is too brittle. You need visibility and an automated tripwire. How do you instrument it?",
    solution: "Use <b>counters</b>: increment a custom counter (e.g. <code>context.getCounter(\"QC\",\"BAD_RECORDS\").increment(1)</code>) for each skipped line, alongside built-in counters like records-read. Counters are aggregated cluster-wide and surfaced in the job report, giving a cheap, exact quality metric per run with no extra shuffle. In the driver, read the counter after the job and <b>fail the pipeline if bad_records exceeds a threshold</b> (absolute or a percentage of total) so a feed that suddenly degrades trips an alert instead of silently corrupting downstream tables. Wire that check into Airflow so a threshold breach blocks the partition from publishing.",
    stack: ["MapReduce", "Airflow"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "mapreduce",
    level: "advanced",
    title: "One reducer stuck at 33% while others finished",
    problem: "A join job's reducers all complete except one, which sits at 33% for an hour then slowly grinds through — the job's runtime is dominated by this single straggler. The input is user-activity data joined on user_id. Logs show that reducer received 40x the data of its peers. Diagnose and fix.",
    solution: "This is <b>reducer-side key skew</b>: a few hot keys (a bot user_id, a null/empty key, or a default 'unknown') hash to one partition, so one reducer gets a giant share of the shuffle. '33%' means it finished shuffle (0-33%) but the sort+reduce over its oversized partition is what's slow. Fixes: (1) <b>salt</b> the hot key — append a random suffix to split it across N reducers, then a second job re-aggregates the salted partials; (2) filter or special-case null/sentinel keys; (3) for skewed joins, switch the hot side to a <b>map-side broadcast</b>. A custom partitioner that spreads known hot keys also works. Adding reducers alone won't help — the same key still lands on one reducer.",
    stack: ["MapReduce", "HDFS"]
  },
  {
    topic: "mapreduce",
    level: "advanced",
    title: "Speculative execution double-writing to an external DB",
    problem: "A reduce task writes aggregated results directly to a Postgres table via JDBC. Occasionally rows appear duplicated in Postgres even though the MR job reports success and each key is emitted once. Nothing is wrong with your reduce logic. What's the root cause and how do you make it safe?",
    solution: "<b>Speculative execution</b> is the culprit: the framework launched a duplicate copy of a slow reduce task on another node, and <i>both</i> completed their external writes before one was killed — MapReduce assumes tasks are side-effect-free and only de-duplicates HDFS output via the OutputCommitter, not your JDBC calls. Fixes: (1) disable speculation for this job (<code>mapreduce.reduce.speculative=false</code>); (2) make writes <b>idempotent</b> — use UPSERT / <code>INSERT ... ON CONFLICT</code> keyed on the business key so a replay is harmless; (3) better, write to HDFS and load to Postgres in a separate committed step. Idempotency is the durable fix because task retries after real failures can also re-run a write.",
    stack: ["MapReduce", "PostgreSQL", "YARN"]
  },
  {
    topic: "mapreduce",
    level: "advanced",
    title: "Container killed: running beyond physical memory limits",
    problem: "A reduce task repeatedly dies with 'Container [pid=...] is running beyond physical memory limits. Current usage: 4.1 GB of 4 GB physical memory used. Killing container.' You bump <code>mapreduce.reduce.java.opts</code> to <code>-Xmx6144m</code> and it gets worse. Explain the mistake and the correct tuning.",
    solution: "The mistake is confusing the <b>JVM heap</b> with the <b>YARN container</b>. YARN allocates a container of <code>mapreduce.reduce.memory.mb</code> and kills it if <i>total</i> process memory (heap + JVM overhead + off-heap buffers) exceeds that. Setting <code>-Xmx6144m</code> inside a 4 GB container guarantees the heap alone blows past the limit. The heap must sit <b>inside</b> the container with headroom: e.g. <code>mapreduce.reduce.memory.mb=8192</code> with <code>-Xmx6144m</code> (leave ~20-25% for non-heap). If memory pressure comes from buffering skewed data or a huge in-reducer collection, also address the algorithm (streaming secondary-sort join, smaller shuffle buffers) rather than only growing containers.",
    stack: ["MapReduce", "YARN"]
  },
  {
    topic: "mapreduce",
    level: "advanced",
    title: "Migrating a 6-stage iterative MR pipeline to Spark",
    problem: "A recommendation model runs as a 6-job MR chain that re-reads and re-writes HDFS between every stage, plus an iterative ALS-style loop that reloads the same 200 GB working set on each of 15 iterations. It takes ~5 hours nightly and is missing its SLA. Justify a migration and where MR should stay.",
    solution: "MR <b>materializes intermediates to disk (HDFS) between every stage</b>, and the iterative loop pays that round-trip 15 times over on the same data — pure I/O overhead. Re-implement as a single <b>Spark</b> application: Spark runs a general <b>DAG</b>, pipelines the 6 stages in memory without HDFS hand-offs, and <code>cache()</code>s the 200 GB working set once so each iteration reuses it in RAM — typically 10-100x faster for iterative workloads. Keep <b>YARN</b> as the resource manager and HDFS as storage. Where MR should stay: stable one-pass batch ETL and legacy Hive/Sqoop pipelines where its maturity and low memory footprint still win, and where in-memory caching gives no benefit.",
    stack: ["MapReduce", "Spark", "HDFS", "YARN"]
  },
  {
    topic: "mapreduce",
    level: "advanced",
    title: "A greedy job monopolizing reduce slots on a shared cluster",
    problem: "On a shared FIFO-scheduled cluster, one analyst's job launches all its reducers immediately at ~0% map completion. They sit idle 'copying' for an hour, holding every reduce container, while higher-priority ETL jobs starve and miss SLAs. What two levers fix this?",
    solution: "Two independent problems. First, the reducers launched too early: raise <code>mapreduce.job.reduce.slowstart.completedmaps</code> toward <b>~0.8-0.9</b> so reducers don't grab containers until most maps finish — early reducers only copy data and otherwise squat on slots. Second, FIFO lets one job hog the cluster: switch to the <b>Fair</b> or <b>Capacity</b> scheduler with per-queue capacity and max-running-task limits, so ETL and ad-hoc analytics live in separate queues and no single job can starve the rest. The scheduler change is the durable fix; slowstart alone still lets a big job dominate its queue.",
    stack: ["MapReduce", "YARN"]
  },
  {
    topic: "mapreduce",
    level: "advanced",
    title: "Speculation firing constantly because of one bad disk",
    problem: "Every night a handful of map tasks run 5-10x slower than their peers, triggering speculative duplicates that waste cluster capacity. The slow tasks always land on the same two DataNodes. Data locality is fine and input sizes are even. Is skew the problem, and what's the real root cause?",
    solution: "This is <b>not data skew</b> — the inputs are even and the slowness is <b>node-localized</b>, so the root cause is <b>hardware</b>: a failing/degraded disk or a saturated NIC on those two nodes makes any task there a straggler, which is exactly what speculative execution is designed to mask. Speculation is a symptom-hider, not a fix: it burns extra containers re-running work that a healthy node would do once. The real remedy is operational — inspect DataNode disk SMART data and I/O wait, decommission or repair the bad nodes, and consider YARN node-health checks / node-labels to stop scheduling on suspect hardware. Left alone, the bad disks also threaten HDFS replication health.",
    stack: ["MapReduce", "HDFS", "YARN"]
  }
);
