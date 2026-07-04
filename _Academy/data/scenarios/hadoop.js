window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "hadoop",
    level: "beginner",
    title: "Choosing a replication factor for a scratch dataset",
    problem: "Your team lands a 40&nbsp;TB intermediate dataset in HDFS every night. It is fully regenerable from source in under an hour, is read once by the next job, then deleted. The cluster is 78% full and storage-bound. A junior engineer left it at the default replication factor of 3. What do you do and why?",
    solution: "Drop replication to <b>2</b> (or even 1) for this path — it is transient and cheaply regenerable, so paying 3× storage for durability you don't need is wasteful. At default 3, 40&nbsp;TB of logical data costs 120&nbsp;TB of raw disk; at 2 it's 80&nbsp;TB, freeing ~40&nbsp;TB on a nearly-full cluster.<ul><li>Set it with <code>hdfs dfs -setrep -w 2 -R /staging/nightly</code>, or write it at rep 2 up front: <code>hdfs dfs -D dfs.replication=2 -put ...</code></li><li><b>Gotcha:</b> rep 1 means a single DataNode loss loses blocks and can fail the downstream job mid-run — acceptable only if you're happy to re-run. Never lower replication on durable, source-of-truth data.</li></ul>",
    stack: ["HDFS"]
  },
  {
    topic: "hadoop",
    level: "beginner",
    title: "The Secondary NameNode is not your backup",
    problem: "A manager insists the cluster is safe because 'we have a Secondary NameNode, so if the NameNode dies we just fail over to it.' The NameNode has no HA configured. Is the manager right? What actually protects you here?",
    solution: "The manager is wrong. The <b>Secondary NameNode is not a standby</b> — it only periodically merges the <code>edits</code> log into <code>fsimage</code> so the edit log doesn't grow unbounded and startup stays fast. If the NameNode dies, HDFS is <b>inaccessible</b>; you'd have to manually restore metadata from the last checkpoint (losing edits since then) and restart. Real protection is <b>NameNode HA</b>: an Active + Standby pair sharing edits via a quorum of JournalNodes, with ZooKeeper + ZKFC handling automatic failover. Also keep the fsimage/edits directory on redundant/remote storage. The Secondary NameNode is a housekeeping helper, full stop.",
    stack: ["HDFS"]
  },
  {
    topic: "hadoop",
    level: "beginner",
    title: "Why one gzip file pins the whole job to a single mapper",
    problem: "An analyst loads a 12&nbsp;GB <code>events.csv.gz</code> into HDFS and runs a Spark/MapReduce scan. The cluster has 200 free cores but the job crawls along using effectively one task. Nothing is broken. Why is this happening, and how do you fix it?",
    solution: "<b>gzip is not splittable.</b> A split must start at a point where a reader can begin decoding, and gzip's stream can only be decoded from the very beginning — so the entire 12&nbsp;GB file becomes a single input split and a single mapper/task, ignoring your 200 cores.<ul><li><b>Fix:</b> re-encode into a splittable format. Best is columnar <b>Parquet/ORC with Snappy</b> (splittable + column pruning). If you must stay row-oriented, use <b>bzip2</b> (splittable) or split into many gzip files so each is its own task.</li><li>Snappy alone on a raw text file is also not splittable — the splittability comes from the container format (Parquet/ORC/SequenceFile), not the codec. That's the common trap.</li></ul>",
    stack: ["HDFS", "Spark"]
  },
  {
    topic: "hadoop",
    level: "beginner",
    title: "Counting input splits",
    problem: "With a 128&nbsp;MB HDFS block size, you copy in three files: 100&nbsp;KB, 130&nbsp;MB, and 260&nbsp;MB. Assuming a standard <code>FileInputFormat</code> (one split per block, no split-combining), how many map tasks launch, and what does this tell you about small files?",
    solution: "Splits are per-block per-file: the 100&nbsp;KB file = <b>1</b> block, 130&nbsp;MB = <b>2</b> blocks (128 + 2), 260&nbsp;MB = <b>3</b> blocks (128 + 128 + 4) → <b>6 map tasks total</b>. The lesson: a 100&nbsp;KB file still costs a whole map task and a NameNode metadata object, the same as a full 128&nbsp;MB block — so thousands of tiny files spawn thousands of near-empty tasks whose scheduling overhead dwarfs their work. This is the seed of the small-files problem; use <code>CombineFileInputFormat</code> or compact them into large files.",
    stack: ["HDFS"]
  },
  {
    topic: "hadoop",
    level: "beginner",
    title: "What actually happens when a DataNode dies",
    problem: "A worker node's disk controller fails at 2&nbsp;AM and it stops responding. On-call gets no alerts about job failures and the morning batch completes on time. A new engineer is surprised nothing broke. Walk through what HDFS did.",
    solution: "Because every block is replicated (default 3×), losing one DataNode loses no data — HDFS just keeps serving from the surviving replicas.<ul><li>The NameNode stops receiving <b>heartbeats</b> from the node; after the timeout (~10.5&nbsp;min default) it marks it <b>dead</b>.</li><li>Blocks that were on it are now <b>under-replicated</b>; the NameNode schedules other DataNodes to copy them back up to factor 3, restoring redundancy automatically.</li><li>In-flight tasks reading from that node fail over to another replica; failed tasks are retried on other nodes (up to 4×). This is exactly the commodity-hardware, scale-out design — expect failure, survive it without human intervention.</li></ul>",
    stack: ["HDFS", "YARN"]
  },
  {
    topic: "hadoop",
    level: "beginner",
    title: "Picking the right guarantee: HDFS vs HBase",
    problem: "A new service needs to (a) store 5 years of raw event history cheaply for occasional full-table analytics, and (b) look up a single user's current profile in single-digit milliseconds from a web request. A teammate wants to put both in HDFS 'to keep it simple.' Good idea?",
    solution: "No — these are two different access patterns and one store can't serve both well.<ul><li><b>HDFS</b> is write-once, read-many, optimized for large sequential scans. It's perfect for (a): cheap durable history you batch-scan. But it has no efficient random point lookup — reading one user means scanning files.</li><li><b>HBase</b> gives low-latency random reads/writes by row key — the right fit for (b), the millisecond profile lookup.</li></ul>Use each for what it's best at: land the history as Parquet/ORC on HDFS, and maintain the serving profile in HBase (often written by the same pipeline). Forcing the point-lookup onto HDFS blows the latency SLA.",
    stack: ["HDFS", "HBase"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "hadoop",
    level: "intermediate",
    title: "Ingest to warehouse: Sqoop → HDFS → Hive without small files",
    problem: "Land daily sales from a MySQL OLTP database into the lake for BI. Constraints: don't hammer the source during business hours, the table is 400&nbsp;M rows growing daily, and a previous naive import created millions of tiny files that bloated the NameNode. Design the pipeline.",
    solution: "Use a nightly <b>Sqoop incremental import</b> so you only pull the delta, not the whole table:<ul><li><code>sqoop import --incremental lastmodified --check-column updated_at --last-value ...</code>, with <code>--num-mappers</code> bounded and a <code>--split-by</code> on an indexed, evenly-distributed key so you don't overload or skew the source.</li><li>Land to a staging HDFS path, then write a <b>Hive external table over ORC partitioned by <code>dt</code></b>. A compaction step merges each day's output into a few large ORC files (target ~256&nbsp;MB+) to keep block/metadata count low.</li><li>Orchestrate with <b>Airflow</b>: source-extract → land → compact → add-partition, with the source read scheduled off-peak. <b>Gotcha:</b> pick a monotonic <code>check-column</code>; using a mutable field without care re-imports or misses rows.</li></ul>",
    stack: ["Sqoop", "HDFS", "Hive", "Airflow"]
  },
  {
    topic: "hadoop",
    level: "intermediate",
    title: "Get legacy MapReduce ETL back under SLA",
    problem: "A chain of legacy MapReduce ETL jobs runs 6+ hours and misses the 6&nbsp;AM SLA. Inputs are gzipped CSV on HDFS; the logic is a series of joins and aggregations materialized to disk between every stage. You can't rewrite everything overnight. What's your highest-leverage set of changes?",
    solution: "The killers are MR's disk-materialization between stages and the non-splittable, non-columnar input.<ul><li><b>Move compute off MapReduce onto an in-memory DAG engine</b> — Hive-on-Tez or Spark SQL — so intermediate stages pipeline in memory instead of writing to HDFS between every step. This alone often cuts runtime by more than half.</li><li><b>Convert inputs to columnar ORC/Parquet + Snappy</b> so scans prune columns and read far less data (and become splittable).</li><li><b>Guarantee resources:</b> put the ETL in a dedicated <b>Capacity/Fair Scheduler queue</b> and tune container memory so it isn't starved by ad-hoc queries. Storage stays on HDFS — you're only swapping the compute layer, which is the safe incremental win.</li></ul>",
    stack: ["Hive", "Tez", "Spark", "YARN", "HDFS"]
  },
  {
    topic: "hadoop",
    level: "intermediate",
    title: "Streaming clickstream lake: batch history + real-time lookups",
    problem: "Capture 50k clickstream events/sec for two consumers: (1) data science wants durable full history for batch ML, (2) the product wants a per-user 'events in last hour' counter readable in milliseconds. Design a pipeline that serves both from one ingest.",
    solution: "Split the serving concerns behind a single buffered ingest.<ul><li><b>Kafka</b> absorbs the firehose and decouples producers from consumers, giving replay and backpressure tolerance.</li><li><b>Spark Structured Streaming on YARN</b> reads the topic once and forks: append-only <b>Parquet on HDFS</b> for cheap durable history (batch/ML), and upsert aggregated per-user counters into <b>HBase</b> for millisecond point reads.</li><li>Use each store for its strength — HDFS for large sequential scans, HBase for random low-latency access. <b>Gotcha:</b> write Parquet in reasonably sized micro-batch files (or compact later) so streaming doesn't recreate the small-files problem; and make the HBase upsert idempotent so at-least-once delivery doesn't double-count.</li></ul>",
    stack: ["Kafka", "Spark", "YARN", "HDFS", "HBase"]
  },
  {
    topic: "hadoop",
    level: "intermediate",
    title: "Sizing YARN containers so jobs stop getting killed",
    problem: "Spark and Hive jobs on YARN intermittently die with 'Container killed by YARN for exceeding memory limits.' Nodes have 128&nbsp;GB RAM and 32 vCores. Someone suggests just raising <code>spark.executor.memory</code> to 100&nbsp;GB. Why is that the wrong instinct, and how do you size containers properly?",
    solution: "A container's YARN footprint is <b>executor heap + off-heap overhead</b>, and it must fit within <code>yarn.nodemanager.resource.memory-mb</code> alongside other containers — a 100&nbsp;GB executor means one giant container per node, wrecking parallelism and still OOMing if overhead is ignored.<ul><li>The kill usually comes from <b>off-heap/overhead</b> (shuffle, Python, native buffers), not heap — so bump <code>spark.executor.memoryOverhead</code> (or reduce heap) rather than inflating heap alone.</li><li>Size for many medium containers: e.g. executors of ~16–24&nbsp;GB with 4–5 cores each, leaving headroom for the NodeManager/OS and matching <code>yarn.scheduler.maximum-allocation-mb</code>.</li><li><b>Gotcha:</b> too many cores per executor causes HDFS/shuffle contention; ~5 cores is a common sweet spot. Right-sizing beats brute-forcing memory.</li></ul>",
    stack: ["YARN", "Spark", "Hive"]
  },
  {
    topic: "hadoop",
    level: "intermediate",
    title: "Partitioning strategy for a Hive table on HDFS",
    problem: "A 2&nbsp;TB/day events table in Hive is queried almost always by date range and sometimes by country (200 countries). An engineer proposes partitioning by <code>(dt, country, user_id)</code> to 'make everything fast.' Evaluate this and propose a better scheme.",
    solution: "Partitioning by <code>user_id</code> is a disaster: millions of user values → millions of tiny partition directories, each a NameNode object with tiny files — the small-files problem at industrial scale, and it slows every query and the metastore.<ul><li><b>Partition by <code>dt</code></b> (the dominant filter) — this gives clean partition pruning on date ranges, the main access pattern. Optionally sub-partition by <code>country</code> only if queries commonly filter it and cardinality (200) stays manageable.</li><li>For <code>user_id</code>, use <b>bucketing</b> (e.g. 256 buckets) instead of partitioning — fixed file count, good for joins/sampling, no metadata explosion.</li><li><b>Rule of thumb:</b> partition on low-to-medium cardinality columns you filter on; bucket or sort on high-cardinality columns. Aim for partition files in the hundreds-of-MB range.</li></ul>",
    stack: ["Hive", "HDFS"]
  },
  {
    topic: "hadoop",
    level: "intermediate",
    title: "Cross-cluster migration of 50 TB with minimal downtime",
    problem: "Migrate 50&nbsp;TB from an aging on-prem Hadoop cluster to a new one while production keeps writing to the old cluster until cutover. You get a short maintenance window at the end. How do you move the data safely and minimize the freeze?",
    solution: "Do a <b>bulk copy first, then incremental catch-up</b>, so the final freeze is tiny.<ul><li>Use <b>DistCp</b> (MapReduce-parallel, restartable) for the initial 50&nbsp;TB: <code>hadoop distcp -update hdfs://oldNN/data hdfs://newNN/data</code>. Throttle bandwidth so it doesn't starve production.</li><li>Take an <b>HDFS snapshot</b> on the source, then use <b>DistCp <code>-diff</code></b> between snapshots to sync only what changed since the last pass — repeat until the delta is small.</li><li>At the maintenance window: stop writes, run one final <code>-diff</code> sync, <b>verify with checksums</b>, then cut over.</li><li><b>Gotcha:</b> version/format differences and permissions/ACLs — use <code>-p</code> to preserve attributes and test a sample before trusting the whole run.</li></ul>",
    stack: ["HDFS", "DistCp"]
  },
  {
    topic: "hadoop",
    level: "intermediate",
    title: "Combiner correctness: average vs sum",
    problem: "A MapReduce job computing per-product <b>sum of sales</b> is fast after adding a Combiner. A colleague copies the pattern to compute per-product <b>average price</b> by dropping in the same reducer as the combiner — and the results come out wrong. What's the bug, and how do you fix averages safely?",
    solution: "A Combiner runs on a <i>subset</i> of a key's values, an unknown number of times — so it's only safe for operations that are <b>associative and commutative</b> where partial results compose. <b>Sum</b> qualifies; <b>average does not</b>: averaging averages of sub-groups is not the true average (avg(avg(1,2), avg(3)) ≠ avg(1,2,3)).<ul><li><b>Fix:</b> make the combiner emit a <b>partial aggregate</b>, not the final metric — output <code>(sum, count)</code> pairs. The combiner and reducer both merge <code>(sum, count)</code>; the reducer divides <code>sum/count</code> only at the very end.</li><li>This 'carry sufficient statistics, finalize last' pattern generalizes to variance, weighted means, etc. The gotcha is treating the combiner output type as the final output type.</li></ul>",
    stack: ["Hadoop", "MapReduce"]
  },
  {
    topic: "hadoop",
    level: "intermediate",
    title: "Landing HDFS data to a cloud warehouse for BI",
    problem: "The analytics team wants Tableau on Snowflake, but the source of truth is 30&nbsp;TB of curated ORC on on-prem HDFS refreshed hourly. You need fresh-ish data in Snowflake without a fragile custom connector or exporting everything each run. Design the sync.",
    solution: "Stage through cloud object storage and load incrementally — don't push HDFS→warehouse directly.<ul><li>Have the HDFS pipeline write each hour's <b>new/changed partitions</b> to <b>cloud storage (S3/GCS/ADLS)</b> as Parquet, using <b>DistCp</b> (it supports object-store targets) or the engine's writer.</li><li>Load into <b>Snowflake with Snowpipe/COPY</b> pointed at the staged partitions, or query in place via an external table — either way only new partitions move, not 30&nbsp;TB each run.</li><li>Orchestrate the land→stage→load chain in <b>Airflow</b> with a sensor on the HDFS partition being ready.</li><li><b>Gotcha:</b> keep partitioning and file sizes warehouse-friendly (hundreds of MB, not tiny files), and make the load idempotent (partition overwrite / MERGE) so a retried task doesn't duplicate rows.</li></ul>",
    stack: ["HDFS", "DistCp", "cloud storage", "Snowflake", "Airflow"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "hadoop",
    level: "advanced",
    title: "One reducer runs for hours: diagnosing skew",
    problem: "A daily Hive/Spark aggregation over 3&nbsp;TB normally finishes in 20&nbsp;min, but today one task has run 3 hours while the other 999 finished long ago. The stage is a <code>GROUP BY customer_id</code>. The cluster is healthy — no dead nodes. Diagnose the root cause and give a fix that survives the next run.",
    solution: "This is classic <b>data skew</b>, not a slow node: one <code>customer_id</code> (often a null/default/'unknown' bucket, or a whale account) hashes to one reducer holding a disproportionate share of rows. Confirm via the reducer's <b>input-record counters</b> — the straggler will show orders of magnitude more input than its peers.<ul><li><b>Fixes:</b> <b>salt the hot key</b> (append a random 0–N suffix, aggregate partially, then re-aggregate), or use a <b>skew join / map-side aggregation</b>. In Spark, enable <b>Adaptive Query Execution skew handling</b> which auto-splits skewed partitions.</li><li>Add a <b>Combiner / partial aggregation</b> so most reduction happens map-side before shuffle.</li><li><b>Trap:</b> just adding reducers or turning on speculative execution won't help — speculation fixes <i>slow nodes</i>, not a single overloaded key. And filter/handle the null/sentinel key explicitly; it's the usual culprit.</li></ul>",
    stack: ["Hive", "Spark", "MapReduce", "YARN"]
  },
  {
    topic: "hadoop",
    level: "advanced",
    title: "Nightly job slows weekly and startup hits safe mode",
    problem: "A nightly Sqoop→Hive pipeline gets slightly slower every week, and occasionally after a NameNode restart the cluster sits in <b>safe mode</b> for 40+ minutes before jobs can run. Two separate symptoms, possibly two separate causes. Debug both from symptom to root cause.",
    solution: "<b>Symptom 1 — long safe mode on restart:</b> on startup the NameNode loads <code>fsimage</code> then replays the <code>edits</code> log, and stays in safe mode until enough block reports arrive. A long replay means <code>edits</code> grew huge → the <b>checkpointing (Secondary/Standby NameNode) isn't running or is failing</b>, so edits never get folded into fsimage. Fix: restore checkpointing on a properly-sized node and verify checkpoint age.<ul><li><b>Symptom 2 — weekly slowdown:</b> Sqoop is likely writing <b>many small files</b> each night (one per mapper, un-compacted), so block/file count climbs steadily — inflating NameNode metadata, planning time, and map-task count. Fix: switch to incremental import and <b>compact into partitioned ORC</b>; enable Hive small-file merge.</li></ul>Both share a theme: unbounded growth of metadata/edit state that nobody was pruning. Confirm with <code>hdfs dfsadmin -report</code> (block/file counts) and checkpoint timestamps.",
    stack: ["Sqoop", "Hive", "HDFS"]
  },
  {
    topic: "hadoop",
    level: "advanced",
    title: "NameNode heap exhaustion at scale",
    problem: "A 6-year-old cluster's NameNode now needs 200&nbsp;GB heap and GC pauses freeze the whole filesystem for seconds. The cluster holds 400&nbsp;M files/blocks but only ~2&nbsp;PB of data — a telling ratio. Jobs also spawn tens of thousands of tiny map tasks. Root cause and a durable remediation plan?",
    solution: "The file-count-to-data ratio screams the <b>small-files problem</b>: each file/dir/block is ~150&nbsp;bytes of NameNode RAM, so 400&nbsp;M objects for only 2&nbsp;PB means the average file is tiny — metadata, not data, is the bottleneck.<ul><li><b>Immediate:</b> <b>compact</b> small files into large Parquet/ORC (target 256&nbsp;MB–1&nbsp;GB) via Spark/Hive; <b>archive cold data</b> with <code>hadoop archive</code> (HAR); use <code>CombineFileInputFormat</code> so old data still reads with few tasks.</li><li><b>Structural:</b> fix the <b>ingestion</b> that creates the files — batch/coalesce writes, add a compaction step to streaming outputs, avoid over-partitioning.</li><li><b>Scale metadata:</b> if genuinely huge, use <b>HDFS Federation</b> (multiple NameNodes, each owning a namespace slice, sharing one DataNode pool) to split heap across NameNodes. Consider <b>Erasure Coding</b> (Hadoop 3) for cold data to cut storage, though it doesn't reduce object count.</li><li><b>Trap:</b> just adding NameNode heap defers the wall and worsens GC pauses — you must reduce object count.</li></ul>",
    stack: ["HDFS", "Spark", "Hive"]
  },
  {
    topic: "hadoop",
    level: "advanced",
    title: "Erasure Coding vs 3× replication for a cold archive",
    problem: "A 5&nbsp;PB compliance archive (Hadoop 3) is written once and read maybe twice a year, but must survive multiple simultaneous failures. Finance wants the ~120% storage overhead of 3× replication cut. Do you switch this data to Erasure Coding? What breaks if you apply EC everywhere?",
    solution: "Yes for <b>this cold, rarely-read data</b>: Erasure Coding (e.g. RS-6-3) stores 6 data + 3 parity blocks, giving ~50% overhead vs 200% for 3× replication while tolerating 3 concurrent losses — huge savings on 5&nbsp;PB with acceptable durability.<ul><li><b>But don't apply EC everywhere.</b> EC trades storage for CPU and network on both write and, critically, <b>reconstruction reads</b>: a lost block must be recomputed from the whole stripe across many DataNodes, and reads lose <b>data locality</b> (a file's stripe is spread across nodes/racks, not co-located). That's fine for cold archives, bad for hot, latency-sensitive, or heavily-read data.</li><li><b>Gotcha:</b> EC has minimum-file-size implications (small files below the stripe waste parity and don't benefit) — so EC + small files is doubly bad. Keep hot/serving datasets on replication; apply EC selectively to large cold files via an EC policy on that path.</li></ul>",
    stack: ["HDFS"]
  },
  {
    topic: "hadoop",
    level: "advanced",
    title: "Kafka → Spark → HDFS: exactly-once and no small files",
    problem: "A Spark Structured Streaming job on YARN consumes Kafka and writes Parquet to HDFS. Two production incidents: (1) after a driver restart, some records appear twice downstream, and (2) HDFS is filling with thousands of ~2&nbsp;MB files per hour, hurting the NameNode. Root-cause and fix both without dropping throughput.",
    solution: "<b>Duplicates:</b> the pipeline is at-least-once. On failure/restart, Spark re-processes the last micro-batch and re-writes output. To get effective exactly-once: enable <b>checkpointing</b> (offsets committed with output) and make the <b>sink idempotent/transactional</b> — write to unique partition paths and commit atomically, or use a table format (Delta/Hudi/Iceberg on HDFS) whose commit is atomic so replays overwrite rather than append. Never rely on Kafka offsets alone; the sink write and offset commit must be coupled.<ul><li><b>Small files:</b> each micro-batch × each output partition creates a file, so short trigger intervals × many partitions = file explosion. Fix by <b>coalescing/repartitioning</b> before write to control file count, <b>lengthening the trigger interval</b>, and running a periodic <b>compaction</b> job (or a table format's auto-compaction) to merge into 128&nbsp;MB+ files.</li><li><b>Trade-off:</b> larger triggers/compaction add latency — tune to the freshness SLA rather than writing tiny files continuously.</li></ul>",
    stack: ["Kafka", "Spark", "YARN", "HDFS"]
  },
  {
    topic: "hadoop",
    level: "advanced",
    title: "Multi-tenant cluster: noisy neighbor starves the SLA job",
    problem: "One YARN cluster serves a critical 6&nbsp;AM SLA ETL, ad-hoc analyst Hive queries, and a data-science team running huge Spark jobs. Some mornings a data scientist launches a job that grabs most of the cluster and the SLA ETL misses its deadline. Design scheduling and isolation so the SLA is protected without leaving the cluster idle off-peak.",
    solution: "The default FIFO-ish behavior lets one greedy app monopolize resources — you need <b>queue-based scheduling with guarantees and preemption</b>.<ul><li>Use the <b>Capacity (or Fair) Scheduler</b> with separate queues: give the <b>SLA ETL queue a guaranteed minimum capacity</b> (e.g. 40%) it can always claim, and cap the ad-hoc/DS queues' guaranteed share.</li><li>Enable <b>elasticity</b>: idle capacity can be borrowed by any queue off-peak (so the cluster isn't wasted), but turn on <b>preemption</b> so when the SLA queue needs its guaranteed share back, YARN reclaims containers from over-consuming queues.</li><li>Add <b>per-user limits</b> and a <b>maximum-application/AM-resource cap</b> so a single DS job can't swallow its whole queue.</li><li><b>Gotcha:</b> guarantees without preemption don't help mid-run — the ETL still waits for the borrower to finish. And size the SLA queue for its real peak, tested, not guessed. Optionally isolate the ETL by node labels for hard separation.</li></ul>",
    stack: ["YARN", "Spark", "Hive"]
  }
);
