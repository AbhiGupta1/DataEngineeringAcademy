window.TOPICS = window.TOPICS || [];
window.TOPICS.push({
  id: "hadoop",
  name: "Apache Hadoop",
  icon: "🐘",
  color: "#66CCFF",
  tagline: "Distributed storage (HDFS) and resource-managed batch processing (YARN) across commodity clusters.",
  sections: [
    {
      title: "What Hadoop Is",
      body: "<b>Hadoop</b> is an open-source framework for <b>distributed storage</b> and <b>distributed processing</b> of massive datasets on clusters of commodity hardware. It scales <i>out</i> (add cheap nodes) not <i>up</i>, and is built to expect and survive hardware failure. Three pillars: <b>HDFS</b> (storage), <b>YARN</b> (resource management), <b>MapReduce</b>/Spark/Tez (processing), glued by <b>Hadoop Common</b>."
    },
    {
      title: "HDFS Fundamentals",
      body: "Files are split into <b>blocks</b> (default 64MB in H1, <b>128MB</b> in H2) and each block is <b>replicated 3×</b> across DataNodes. Write-once-read-many. <b>Rack awareness</b> places replicas across racks (one local, two remote) to survive a rack failure while keeping reads cheap. Metadata lives in NameNode RAM."
    },
    {
      title: "HDFS Daemons",
      body: "<ul><li><b>NameNode</b> (master): all filesystem metadata in RAM; persists to <code>fsimage</code> + <code>edits</code>. If down, HDFS is inaccessible — not commodity hardware.</li><li><b>DataNode</b> (slaves): store/serve blocks; send heartbeats + block reports.</li><li><b>Secondary NameNode</b>: <b>NOT a backup</b> — merges edits into fsimage checkpoints to stop edit-log bloat.</li></ul>"
    },
    {
      title: "YARN Architecture",
      body: "<b>YARN</b> decouples resource management from processing so many engines share the cluster.<ul><li><b>ResourceManager</b> (master): global scheduler, allocates containers.</li><li><b>NodeManager</b> (per worker): launches/monitors containers, reports usage.</li><li><b>ApplicationMaster</b> (per job): negotiates resources, runs and monitors the job's tasks.</li><li><b>Container</b>: a memory+vCore bundle where a task runs.</li></ul>"
    },
    {
      title: "MapReduce Model",
      body: "<b>Map</b> processes an input split in parallel → emits intermediate <code>(key,value)</code> pairs. <b>Shuffle &amp; Sort</b> partitions (Hash partitioner), sorts by key, and moves data so all values for a key reach one reducer. <b>Reduce</b> aggregates per key and writes to HDFS. A <b>Combiner</b> pre-aggregates map-side to cut shuffle traffic.",
      code: { lang: "python", src: "# streaming mapper\nimport sys\nfor line in sys.stdin:\n    for w in line.split():\n        print(f\"{w}\\t1\")" }
    },
    {
      title: "Read & Write Paths",
      body: "<b>Write:</b> client asks NameNode → gets target DataNodes → writes a <b>replication pipeline</b> DN1→DN2→DN3, ACKs flow back, block commits, NameNode records locations. <b>Read:</b> client asks NameNode for block locations (returned <b>sorted by proximity</b>) → streams each block from the nearest live replica, verifying checksums and failing over to the next replica if needed."
    },
    {
      title: "High Availability & Federation",
      body: "<b>HA</b> removes the NameNode single-point-of-failure: Active + Standby NameNodes share edits via a <b>quorum of JournalNodes</b>; <b>ZooKeeper + ZKFC</b> auto-promote the Standby on failure. <b>Federation</b> runs multiple independent NameNodes, each owning a slice of the namespace but sharing one DataNode pool — scaling metadata past one NameNode's RAM."
    },
    {
      title: "Fault Tolerance",
      body: "Missed <b>heartbeats</b> mark a DataNode dead; because blocks are replicated, reads/writes continue from surviving replicas and the NameNode re-replicates under-replicated blocks back to factor 3. Failed tasks are retried (up to 4×) on other nodes. <b>Speculative execution</b> launches a duplicate of a straggler task; the first to finish wins."
    },
    {
      title: "File Formats & Compression",
      body: "<b>Columnar</b>: Parquet, ORC — best for analytics (column pruning, predicate pushdown). <b>Row binary</b>: Avro (schema evolution), SequenceFile (splittable K/V). <b>Codecs</b>: Snappy/LZO (fast, preferred for hot data), bzip2 (splittable, slow), <b>gzip is NOT splittable</b> (forces one mapper). Prefer splittable or columnar formats for parallelism."
    },
    {
      title: "The Small-Files Problem",
      body: "Every file, directory, and block is a <b>~150-byte object in NameNode RAM</b>, so millions of tiny files exhaust NameNode heap and spawn one wasteful map task each. Fixes: <b>HAR</b> archives, <b>SequenceFile/Avro</b> containers, <b>CombineFileInputFormat</b>, or compaction jobs merging small files into large Parquet/ORC."
    },
    {
      title: "Hadoop Ecosystem",
      body: "<b>Hive</b> (SQL warehouse) · <b>Pig</b> (data-flow scripting) · <b>HBase</b> (NoSQL low-latency random access) · <b>Spark</b> (fast in-memory engine) · <b>Sqoop</b> (RDBMS⇄HDFS) · <b>Flume</b> (log streaming) · <b>Kafka</b> (pub/sub) · <b>Oozie/Airflow</b> (orchestration) · <b>ZooKeeper</b> (coordination/HA)."
    },
    {
      title: "Hadoop 1 vs 2 vs 3",
      body: "<b>H1:</b> JobTracker/TaskTracker, MapReduce-only, single NameNode SPOF, 64MB blocks. <b>H2:</b> <b>YARN</b> (RM/NM/AM), any engine, <b>HA + Federation</b>, 128MB blocks. <b>H3:</b> multiple standby NameNodes and <b>Erasure Coding</b> (~50% storage savings vs 3× replication)."
    }
  ],
  flashcards: [
    { front: "HDFS", back: "Hadoop Distributed File System — master/slave storage layer; splits files into replicated blocks across DataNodes." },
    { front: "NameNode", back: "Master daemon holding all filesystem metadata in RAM (fsimage + edits). Single point of failure without HA; must be reliable, high-memory." },
    { front: "DataNode", back: "Slave daemon storing/serving actual data blocks; sends heartbeats and block reports to the NameNode." },
    { front: "Secondary NameNode", back: "NOT a backup. Periodically merges edits into fsimage checkpoints to keep the edit log from growing unbounded." },
    { front: "Default block size", back: "64MB in Hadoop 1; 128MB in Hadoop 2 (often 256MB in Hadoop 3). Large blocks cut seek overhead and NameNode metadata." },
    { front: "Replication factor", back: "Default 3 — each block stored on 3 DataNodes for fault tolerance. Set with hdfs dfs -setrep." },
    { front: "Rack awareness", back: "Replica-placement policy: one replica local rack, two on a remote rack — survives a rack failure while keeping reads cheap." },
    { front: "YARN", back: "Yet Another Resource Negotiator — resource management + scheduling layer that lets many engines (MR, Spark, Tez) share the cluster." },
    { front: "ResourceManager", back: "YARN master: global scheduler that allocates containers to applications across the cluster." },
    { front: "NodeManager", back: "YARN per-worker daemon that launches/monitors containers and reports resource usage to the ResourceManager." },
    { front: "ApplicationMaster", back: "One per job: negotiates containers from the RM and manages the job's tasks and task-level fault tolerance." },
    { front: "Container", back: "A bundle of resources (memory + vCores) on a node where a YARN task actually runs." },
    { front: "Heartbeat", back: "Periodic liveness signal from DataNode to NameNode. Missed heartbeats mark the node dead and trigger re-replication." },
    { front: "InputSplit vs Block", back: "Block = physical on-disk chunk (records can straddle). InputSplit = logical unit per mapper, respecting record boundaries." },
    { front: "Shuffle phase", back: "Between map and reduce: partitions, sorts, and transfers intermediate pairs so all values for a key reach one reducer." },
    { front: "Combiner", back: "A map-side mini-reducer that pre-aggregates output before shuffle to cut network traffic. Must be associative/commutative." },
    { front: "Speculative execution", back: "Launches a duplicate of a slow straggler task on another node; first to finish wins, the other is killed." },
    { front: "Small-files problem", back: "Each file/dir/block is ~150B in NameNode RAM; millions of tiny files exhaust heap. Fix with HAR, SequenceFiles, or compaction." },
    { front: "DistCp", back: "Distributed Copy — MapReduce-based parallel tool for large inter/intra-cluster HDFS copies (migration, backup)." },
    { front: "HA (High Availability)", back: "Active + Standby NameNodes share edits via JournalNodes; ZooKeeper + ZKFC auto-failover, removing the NameNode SPOF." }
  ],
  quiz: [
    { q: "What is the default HDFS block size in Hadoop 2?", options: ["64 MB", "128 MB", "256 MB", "512 MB"], answer: 1, explain: "Hadoop 2 defaults to 128 MB (Hadoop 1 was 64 MB); large blocks cut seek overhead and NameNode metadata." },
    { q: "Which statement about the Secondary NameNode is TRUE?", options: ["It is a hot standby for the NameNode", "It stores block data", "It merges edits into fsimage checkpoints", "It schedules MapReduce tasks"], answer: 2, explain: "The Secondary NameNode is a checkpointing helper — it merges edits into fsimage, NOT a backup or failover node." },
    { q: "What is the default replication factor in HDFS?", options: ["1", "2", "3", "5"], answer: 2, explain: "Default is 3 replicas per block for fault tolerance." },
    { q: "Which YARN component exists once per running job?", options: ["ResourceManager", "NodeManager", "ApplicationMaster", "NameNode"], answer: 2, explain: "Each application gets its own ApplicationMaster to negotiate resources and manage its tasks." },
    { q: "How many input splits for files of 64KB, 65MB, 127MB with a 64MB block?", options: ["3", "4", "5", "6"], answer: 2, explain: "1 (64KB) + 2 (65MB) + 2 (127MB) = 5 splits, one per block boundary." },
    { q: "Which compression codec is NOT splittable?", options: ["bzip2", "gzip", "LZO", "Snappy"], answer: 1, explain: "gzip is not splittable, forcing a single mapper over the whole file; bzip2 is splittable." },
    { q: "What does a heartbeat indicate in HDFS?", options: ["A block is corrupt", "A DataNode is alive and healthy", "A job finished", "The NameNode restarted"], answer: 1, explain: "Heartbeats are periodic liveness signals from DataNodes; missing them marks a node dead and triggers re-replication." },
    { q: "Which best describes an InputSplit?", options: ["Physical on-disk chunk", "Logical unit fed to one mapper respecting record boundaries", "A replicated block", "A YARN container"], answer: 1, explain: "InputSplit is logical (respects records); a block is the physical division and a record can straddle two blocks." },
    { q: "What is the purpose of the shuffle phase?", options: ["Read input files", "Partition, sort, and move intermediate pairs to reducers", "Replicate blocks", "Launch containers"], answer: 1, explain: "Shuffle ensures all values for a key land on the same reducer via partition→sort→transfer." },
    { q: "Which is a valid fix for the small-files problem?", options: ["Increase replication factor", "Merge files into SequenceFiles/ORC or use HAR", "Reduce block size", "Add more NameNodes only"], answer: 1, explain: "Compact small files into large containers (SequenceFile/Avro/ORC) or HAR archives to save NameNode RAM." },
    { q: "Is YARN a replacement for MapReduce?", options: ["Yes, it removes MapReduce", "No, MapReduce runs as one application on YARN", "Yes, only for Spark", "No, they are unrelated"], answer: 1, explain: "YARN is the resource layer (MR2); MapReduce becomes just one app on it, alongside Spark, Tez, etc." },
    { q: "Which tool does parallel copies between HDFS clusters?", options: ["Sqoop", "Flume", "DistCp", "Oozie"], answer: 2, explain: "DistCp (Distributed Copy) uses MapReduce to parallelize large inter-cluster copies." },
    { q: "In Hadoop HA, what enables automatic NameNode failover?", options: ["Secondary NameNode", "ZooKeeper + ZKFC + JournalNodes", "ResourceManager", "Combiner"], answer: 1, explain: "Standby shares edits via JournalNodes; ZooKeeper + ZKFC detect failure and promote the Standby automatically." },
    { q: "Which command changes a file's replication factor?", options: ["hdfs dfs -setrep", "hdfs dfs -chmod", "hdfs fsck", "yarn application -kill"], answer: 0, explain: "hdfs dfs -setrep -w N -R /path sets the replication factor." },
    { q: "What new feature in Hadoop 3 reduces storage overhead vs 3× replication?", options: ["Federation", "Erasure Coding", "Rack awareness", "Speculative execution"], answer: 1, explain: "Erasure Coding provides fault tolerance with ~50% storage savings compared to 3× replication." }
  ],
  qa: [
    { level: "basic", q: "What is Apache Hadoop?", a: "An open-source framework for distributed storage (HDFS) and distributed processing (MapReduce on YARN) of large datasets on commodity hardware. It scales horizontally and survives node failures." },
    { level: "basic", q: "What are the core components of Hadoop?", a: "HDFS (storage), YARN (resource management), MapReduce (batch processing), and Hadoop Common (shared libraries/utilities)." },
    { level: "basic", q: "What are the three cluster run modes?", a: "Standalone/Local (single JVM, no daemons), Pseudo-distributed (all daemons on one node), and Fully-distributed (daemons across a real multi-node cluster)." },
    { level: "basic", q: "What are the HDFS daemons?", a: "NameNode (metadata master), DataNode (block storage slaves), and Secondary NameNode (checkpointing helper)." },
    { level: "basic", q: "What is a block and its default size?", a: "The minimum unit HDFS reads/writes. Default 128MB in Hadoop 2 (64MB in Hadoop 1). Large blocks cut seek overhead and metadata." },
    { level: "basic", q: "What does the jps command do?", a: "Java Process Status — lists running JVMs so you can confirm which Hadoop daemons (NameNode, DataNode, RM, NM) are up.", code: { lang: "bash", src: "jps" } },
    { level: "basic", q: "Is the NameNode commodity hardware?", a: "No. The whole cluster depends on it and it holds all metadata in RAM, so it must be a reliable, high-memory, high-availability machine." },
    { level: "intermediate", q: "NameNode vs Secondary NameNode — is the secondary a backup?", a: "No. The NameNode serves live metadata (fsimage + edits). The Secondary NameNode merges edits into fsimage checkpoints to prevent edit-log bloat. It is a checkpointing helper, not a hot standby." },
    { level: "intermediate", q: "What are fsimage and edits?", a: "fsimage is a snapshot of the filesystem namespace; edits is the append-only journal of changes since the last checkpoint. On startup the NameNode loads fsimage and replays edits." },
    { level: "intermediate", q: "What is rack awareness?", a: "The NameNode's replica-placement policy across racks — typically one replica local, two remote — so the cluster survives a rack failure while keeping most reads rack-local (cheaper network)." },
    { level: "intermediate", q: "InputSplit vs Block?", a: "A block is the physical on-disk chunk (a record can span two blocks). An InputSplit is the logical unit fed to one mapper, respecting record boundaries. RecordReader converts a split into key/value pairs." },
    { level: "intermediate", q: "What is the shuffle phase and why does it matter?", a: "The phase between map and reduce that partitions, sorts, and transfers intermediate pairs so all values for a key reach the same reducer. It is the network-heavy step; combiners and compression reduce its cost." },
    { level: "intermediate", q: "What is a Combiner?", a: "A map-side mini-reducer that pre-aggregates a mapper's output before shuffle, cutting network traffic. It must be associative/commutative to be safe." },
    { level: "intermediate", q: "What is speculative execution?", a: "If a task runs unusually slowly (a straggler), the framework launches a duplicate on another node; whichever finishes first wins and the other is killed, protecting job latency." },
    { level: "intermediate", q: "How do you override the replication factor?", a: "Use setrep, or set it per-file at copy time.", code: { lang: "bash", src: "hdfs dfs -setrep -w 2 -R /path\nhdfs dfs -D dfs.replication=2 -put file /path" } },
    { level: "intermediate", q: "What are the main Hadoop config files?", a: "core-site.xml (fs.defaultFS), hdfs-site.xml (replication, block size), mapred-site.xml (MR framework), yarn-site.xml (RM, scheduler) — under etc/hadoop/." },
    { level: "advanced", q: "Walk through the HDFS write path.", a: "Client calls NameNode create() (permission check, returns target DataNodes). Client writes a replication pipeline DN1→DN2→DN3, forwarding packets down the chain. ACKs flow back up; once all replicas persist a block it commits and the NameNode records its locations. Repeat per block." },
    { level: "advanced", q: "Walk through the HDFS read path.", a: "Client asks NameNode for block locations; NameNode returns DataNodes sorted by proximity (rack-aware). Client streams each block from the nearest live replica, verifying checksums and failing over to the next replica if needed." },
    { level: "advanced", q: "How does HDFS High Availability work?", a: "Active + Standby NameNodes share edits through a quorum of JournalNodes; DataNodes report to both. ZooKeeper + ZKFC monitor health and auto-promote the Standby on failure, eliminating the NameNode SPOF." },
    { level: "advanced", q: "What is HDFS Federation?", a: "Multiple independent NameNodes each own a portion of the namespace (a namespace volume) but share one pool of DataNodes. It scales metadata horizontally past a single NameNode's memory and isolates tenants." },
    { level: "advanced", q: "What happens when a DataNode fails?", a: "The NameNode stops receiving heartbeats and marks it dead. Since blocks are replicated, work continues from surviving replicas. The NameNode detects under-replicated blocks and instructs other DataNodes to create new replicas back to the target factor; a rebalance may follow." },
    { level: "advanced", q: "What is the small-files problem and how do you fix it?", a: "Each file/dir/block is ~150 bytes in NameNode RAM, so millions of tiny files exhaust heap and create wasteful map tasks. Fixes: HAR archives, SequenceFiles/Avro containers, CombineFileInputFormat, or compaction into larger files." },
    { level: "advanced", q: "Is YARN a replacement for MapReduce?", a: "No. YARN is the generic resource-management/scheduling layer (Hadoop 2.0 / MR2). MapReduce becomes just one application on YARN; Spark, Tez, and Flink run on it too. It is backward-compatible with existing MR jobs." },
    { level: "advanced", q: "What does the ApplicationMaster do?", a: "One per job: requests containers from the ResourceManager, launches/monitors the job's tasks via NodeManagers, and handles task-level fault tolerance — decoupling per-job scheduling from the cluster-wide RM." },
    { level: "advanced", q: "Which compression codecs are splittable and why care?", a: "bzip2 is splittable; gzip is NOT (forces one mapper). Snappy/LZO are fast and preferred for hot data. Splittability lets multiple mappers process one file in parallel. Columnar formats (Parquet/ORC) sidestep this and add column pruning." },
    { level: "scenario", q: "NameNode heap is exhausted and jobs launch thousands of tiny map tasks. Diagnose and fix.", a: "Classic small-files problem. Confirm with hdfs fsck and dfsadmin -report (huge block/file count vs modest data). Fix by compacting small files into large Parquet/ORC via Spark/Hive, or archive cold data with hadoop archive. Configure ingestion to write fewer, larger files and enable Hive small-file merge." },
    { level: "scenario", q: "A nightly Sqoop import into Hive slows weekly and the cluster sometimes enters safe mode at startup. What is wrong?", a: "The Secondary NameNode is likely not running, so edits grows unbounded and startup takes long merging it (safe mode). Restore checkpointing on a separate NameNode-sized machine. Separately, Sqoop may create many small files — switch to incremental import and compact into partitioned ORC." },
    { level: "scenario", q: "One reducer runs for hours while the rest finish in minutes. Why and how do you fix it?", a: "Data skew — one key has disproportionate values, overloading its reducer (or a straggler node). Confirm via reducer input-record counters. Fixes: add a Combiner, use a custom partitioner or salting to spread the hot key, increase reducers, or enable speculative execution if it is a slow node." },
    { level: "scenario", q: "Copy 50 TB from an old Hadoop cluster to a new one with minimal downtime. Approach?", a: "Use hadoop distcp for parallel, restartable transfer. Run in waves, use -update/-diff for incremental syncs to catch changes, verify with checksums, and cut over once the delta is tiny. Throttle bandwidth to protect production jobs.", code: { lang: "bash", src: "hadoop distcp -update hdfs://oldNN/data hdfs://newNN/data" } }
  ],
  scenarios: [
    {
      title: "Ingest to Warehouse (Sqoop to HDFS to Hive)",
      problem: "Land daily sales from a MySQL OLTP database into the data lake for BI without hammering the source or drowning the NameNode in small files.",
      solution: "Nightly Sqoop incremental import (--incremental lastmodified --check-column updated_at) writes to a staging HDFS path as Avro/Parquet. A Hive external table over partitioned ORC (partitioned by dt) exposes it to analysts. A compaction step merges the day's files into a few large ORC files to keep block count low. Orchestrated by Oozie/Airflow with a dependency on the source-extract task.",
      stack: ["Sqoop", "HDFS", "Hive", "Airflow"]
    },
    {
      title: "Streaming Clickstream Lake (Kafka to Spark to HDFS + HBase)",
      problem: "Capture high-velocity web clickstream for both batch analytics and real-time user-profile lookups.",
      solution: "Kafka buffers events; Spark Structured Streaming on YARN reads topics, writes append-only Parquet to HDFS for batch/ML, and upserts aggregated per-user counters into HBase for millisecond lookups. HDFS gives cheap durable history; HBase gives random low-latency access — each used for what it is best at.",
      stack: ["Kafka", "Spark", "YARN", "HDFS", "HBase"]
    },
    {
      title: "ETL Migration off MapReduce (Hive-on-Tez / Spark)",
      problem: "Legacy MapReduce ETL jobs take 6+ hours and miss the morning SLA.",
      solution: "Keep HDFS storage; move compute onto YARN with Hive-on-Tez or Spark SQL (in-memory DAG execution, far faster than chained MR). Convert row/CSV inputs to columnar ORC/Parquet with Snappy so scans prune columns and read less data. Tune YARN container memory and use the Capacity Scheduler to guarantee the ETL queue its resources.",
      stack: ["Hive", "Tez", "Spark", "YARN", "HDFS"]
    },
    {
      title: "Cross-cluster DR & Rebalancing",
      problem: "A cluster is unbalanced after adding new DataNodes, and there is no disaster-recovery copy.",
      solution: "Run hdfs balancer -threshold 5 to even block distribution. For DR, schedule hadoop distcp snapshots of critical directories to a secondary cluster, using HDFS snapshots for consistent point-in-time copies and -diff for incremental sync.",
      stack: ["HDFS", "DistCp", "Balancer"]
    }
  ]
});
