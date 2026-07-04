window.TOPICS = window.TOPICS || [];
window.TOPICS.push({
  id: "mapreduce",
  name: "Hadoop MapReduce",
  icon: "🗺️",
  color: "#e8622c",
  tagline: "A programming model for processing huge datasets in parallel across a cluster with map and reduce functions.",
  sections: [
    {
      title: "The MapReduce Paradigm",
      body: "MapReduce expresses a computation as two functions the framework parallelizes for you:<br><b>map(k1,v1) → list(k2,v2)</b> transforms each record into intermediate key-value pairs; <b>reduce(k2, list(v2)) → list(k3,v3)</b> aggregates all values sharing a key.<br>You write two functions; Hadoop handles splitting, scheduling, shuffle, sort, retries and writing results to HDFS. Introduced by Google (2004), open-sourced in Hadoop, and now runs on <b>YARN</b>.",
      code: { lang: "text", src: "map(docId, line)      -> emit (word, 1)\nreduce(word, [1,1,1]) -> emit (word, 3)" }
    },
    {
      title: "The Phases & Key-Value Flow",
      body: "The full pipeline: <b>InputFormat → RecordReader → Map → Combiner → Partitioner → Shuffle → Sort → Reduce → OutputFormat</b>.<br><ul><li><b>Input split</b>: logical division of input, one per mapper.</li><li><b>Map</b>: emits intermediate pairs to local disk.</li><li><b>Combiner</b>: optional local mini-reduce.</li><li><b>Partitioner</b>: routes each key to a reducer.</li><li><b>Shuffle</b>: transfers map output to reducers over the network.</li><li><b>Sort</b>: keys sorted before reduce (values are NOT).</li><li><b>Reduce</b>: aggregates each key's values, writes to HDFS.</li></ul>",
      code: { lang: "text", src: "Input -> Split -> Map -> Combine -> Partition\n     -> SHUFFLE -> Sort -> Reduce -> Output" }
    },
    {
      title: "Split vs Block",
      body: "A <b>MapReduce split</b> is a <i>logical</i> pointer (file, offset, length) that contains no data. An <b>HDFS block</b> is a <i>physical</i> 128 MB chunk replicated 3x. A record can start in block-a and end in block-b; MapReduce never works on physical blocks, only on logical splits. The RecordReader handles boundaries so every record is processed by exactly one mapper.",
      code: { lang: "text", src: "Block = physical chunk on disk (128MB, x3)\nSplit = logical pointer -> 1 mapper each" }
    },
    {
      title: "RecordReader & InputFormat/OutputFormat",
      body: "<b>InputFormat</b> validates input, computes splits (getSplits), and provides a <b>RecordReader</b> that converts bytes into (key,value) records. Default: <b>TextInputFormat</b> with <b>LineRecordReader</b> (key=byte offset, value=line). To make a file non-splittable, return false from isSplitable(). <b>OutputFormat</b> + RecordWriter write results; default <b>TextOutputFormat</b> produces one <code>part-r-nnnnn</code> file per reducer.",
      code: { lang: "java", src: "// whole-file mapper: no splitting\n@Override protected boolean isSplitable(JobContext c, Path p) {\n    return false;\n}" }
    },
    {
      title: "Number of Mappers & Reducers",
      body: "<b>Mappers</b> = number of input splits (one map task per split). Not set directly — influenced by block size and split.minsize/maxsize. Rule of thumb: if a task runs <30-40s, use bigger splits.<br><b>Reducers</b> are set by the job via <code>mapreduce.job.reduces</code>; set it near the cluster's reduce-slot count. <b>0 reducers = map-only job</b> (output goes straight to HDFS, no shuffle).",
      code: { lang: "bash", src: "# set reducers for a job\nhadoop jar job.jar Main -D mapreduce.job.reduces=8 /in /out" }
    },
    {
      title: "Combiner & Partitioner",
      body: "The <b>combiner</b> is a mini-reducer that aggregates map output <i>locally</i> before shuffle, cutting network traffic. Constraints: its I/O types must match the mapper's output types, it's valid only for commutative/associative ops (sum, max, count — not average), and its execution is <b>not guaranteed</b>.<br>The <b>partitioner</b> decides which reducer each key goes to. Default <b>HashPartitioner</b>: <code>(key.hashCode() &amp; MAX) % numReducers</code>, guaranteeing all values for a key hit one reducer.",
      code: { lang: "java", src: "job.setCombinerClass(SumReducer.class); // sum is safe\n// custom routing:\njob.setPartitionerClass(MyPartitioner.class);" }
    },
    {
      title: "Reducer's 3 Sub-phases",
      body: "The reduce phase is <b>Shuffle → Sort → Reduce</b>, mapped to the progress bar: <b>0-33% shuffle, 34-66% sort, 67-100% reduce</b>. Reducers appear \"stuck at 33%\" because shuffle can start early but sort/reduce can't begin until <b>all mappers finish</b>. Control shuffle start with <code>mapreduce.job.reduce.slowstart.completedmaps</code> (0.0=immediately, 1.0=after all maps; ~0.8 on busy clusters).",
      code: { lang: "text", src: "0-33%  = shuffle (copy, overlaps maps)\n34-66% = sort/merge\n67-100%= your reduce() logic" }
    },
    {
      title: "Speculative Execution & Data Locality",
      body: "A <b>straggler</b> is an unusually slow task. <b>Speculative execution</b> launches a duplicate on another node and keeps whichever finishes first — trading resources for lower tail latency. <b>Disable it for side-effecting tasks</b> (e.g. external DB writes) to avoid double-writes.<br><b>Data locality</b>: the scheduler runs each map task on a node holding a local replica of its block (node-local → rack-local → off-rack). \"Move compute to the data.\"",
      code: { lang: "bash", src: "-D mapreduce.map.speculative=false\n-D mapreduce.reduce.speculative=false" }
    },
    {
      title: "Counters & Distributed Cache",
      body: "<b>Counters</b> are cluster-wide aggregated stats per job (records read, bytes written, bad records, or custom ones) — the standard lightweight metrics/validation mechanism.<br>The <b>distributed cache</b> ships large read-only files (jars, lookup tables, config) to every node <b>once per job</b>, before tasks run. This underpins <b>map-side joins</b> (broadcast the small table to all mappers).",
      code: { lang: "java", src: "context.getCounter(\"QC\", \"BAD_RECORDS\").increment(1);\njob.addCacheFile(new URI(\"/lookup/dim.csv#dim\"));" }
    },
    {
      title: "Joins: Map-side vs Reduce-side",
      body: "<b>Map-side join</b>: broadcast the small table via the distributed cache, load it into a hash map in each mapper's setup(), enrich rows — <b>no shuffle</b>. Best when one side fits in memory.<br><b>Reduce-side join</b>: both mappers emit (joinKey, taggedRecord); the partitioner sends all records for a key to one reducer, which joins them. Handles two huge tables but pays the full shuffle cost.",
      code: { lang: "text", src: "Map-side  : small table in cache -> no shuffle\nReduce-side: tag + shuffle both -> join in reducer" }
    },
    {
      title: "Why Spark Replaced MapReduce",
      body: "MapReduce materializes intermediate output to <b>disk (HDFS) between every stage</b>. That disk I/O — plus the network shuffle it feeds — dominates runtime, and <b>iterative algorithms</b> (ML, graph) pay it on every iteration. <b>Spark</b> keeps intermediates <b>in memory</b> (RDD/DataFrame) and runs a general <b>DAG</b>, eliminating the round-trips — typically 10-100x faster for iterative jobs. MapReduce still runs underneath older Hive/Sqoop/Pig batch pipelines.",
      code: { lang: "text", src: "MR:    Map -> DISK -> Reduce -> DISK -> Map ...\nSpark: in-memory DAG, spill only under pressure" }
    },
    {
      title: "YARN Architecture",
      body: "On Hadoop 2.x+ MapReduce runs on YARN: the <b>ResourceManager</b> is the cluster scheduler handing out <b>containers</b>; a per-job <b>ApplicationMaster</b> negotiates containers and monitors map/reduce tasks; per-node <b>NodeManagers</b> launch containers and enforce memory limits. Each task runs in its own JVM inside a container. Legacy names: JobTracker (≈RM+AM), TaskTracker (≈NM).",
      code: { lang: "properties", src: "mapreduce.map.memory.mb=4096\nmapreduce.map.java.opts=-Xmx3072m  # heap < container" }
    }
  ],
  flashcards: [
    { front: "map() signature", back: "map(k1, v1) → list(k2, v2): transforms each input record into zero or more intermediate key-value pairs." },
    { front: "reduce() signature", back: "reduce(k2, list(v2)) → list(k3, v3): aggregates all values that share the same intermediate key." },
    { front: "MapReduce split vs HDFS block", back: "Split = logical pointer (file, offset, length), no data, 1 per mapper. Block = physical 128MB chunk on disk, replicated 3x." },
    { front: "Number of mappers", back: "Equals the number of input splits — one map task per split. Not set directly; influenced by block size and split min/max size." },
    { front: "Number of reducers", back: "Set by the job via mapreduce.job.reduces. 0 reducers = map-only job (no shuffle, output straight to HDFS)." },
    { front: "Combiner", back: "A local 'mini-reducer' on a single mapper's output. Cuts shuffle traffic. Types must match mapper output; commutative/associative only; not guaranteed to run." },
    { front: "Partitioner (default)", back: "Decides which reducer each key goes to. Default HashPartitioner: (key.hashCode() & MAX) % numReducers." },
    { front: "Shuffle", back: "The transfer of map output from mappers to reducers over the network. Can start before all maps finish (data copy only)." },
    { front: "Sort in MapReduce", back: "Framework sorts intermediate KEYS before reduce. Values within a key are NOT sorted (use secondary sort for that)." },
    { front: "Reducer's 3 phases", back: "Shuffle (0-33%) → Sort (34-66%) → Reduce (67-100%). 'Stuck at 33%' = waiting for all mappers to finish." },
    { front: "RecordReader", back: "Reads (key,value) pairs from an InputSplit, converting the byte view to a record view for the mapper. Default LineRecordReader." },
    { front: "Default InputFormat / type", back: "TextInputFormat / Text. Key = byte offset (LongWritable), value = line (Text)." },
    { front: "Speculative execution", back: "Launches a duplicate of a slow 'straggler' task on another node; keeps whichever finishes first. Disable for side-effecting tasks." },
    { front: "Straggler", back: "A map or reduce task that takes unusually long to finish (bad disk, hot node, skewed data)." },
    { front: "Data locality", back: "Scheduling a map task on a node that holds a local replica of its block. Preference: node-local → rack-local → off-rack." },
    { front: "Distributed cache", back: "Ships large read-only files (jars, lookup tables) to every node once per job, before tasks run. Enables map-side joins." },
    { front: "Map-side vs reduce-side join", back: "Map-side: broadcast small table via cache, no shuffle. Reduce-side: tag records, shuffle both, join in the reducer (handles two huge tables)." },
    { front: "Combiner vs reducer difference", back: "Combiner runs locally on ONE mapper's output; reducer runs after shuffle on data from MANY mappers. Combiner I/O types must match mapper output." },
    { front: "Why Spark beats MapReduce", back: "MR writes intermediate data to disk between every stage; Spark keeps it in memory via a DAG. Huge win for iterative (ML/graph) jobs." },
    { front: "Where is mapper output stored?", back: "On the local disk of the mapper node (not HDFS), as intermediate data. Cleaned up after the job completes." },
    { front: "OutputCommitter", back: "Manages commit of a job/task. Default FileOutputCommitter: creates temp dirs, decides if a task needs commit, applies it, cleans up." },
    { front: "part-r-nnnnn", back: "The output file each reducer writes; nnnnn is the partition id. Merge them with 'hadoop fs -getmerge'." }
  ],
  quiz: [
    { q: "What is the difference between a MapReduce split and an HDFS block?", options: ["They are identical", "Split is logical (a pointer); block is physical data on disk", "Block is logical; split is physical", "Both are physical chunks"], answer: 1, explain: "A split is a logical pointer (file, offset, length) with no data; a block is a physical 128MB chunk replicated across DataNodes." },
    { q: "How is the number of mappers determined?", options: ["Set via mapreduce.job.maps", "Equal to the number of reducers", "Equal to the number of input splits", "Always 2 per node"], answer: 2, explain: "One map task is spawned per input split, so the number of mappers equals the number of splits." },
    { q: "Which is TRUE about sorting in MapReduce?", options: ["Both keys and values are sorted", "Keys are sorted; values within a key are not", "Values are sorted; keys are not", "Nothing is sorted"], answer: 1, explain: "The framework sorts intermediate keys before reduce, but values within a key are unordered — use secondary sort to order values." },
    { q: "A combiner is safe to use when the operation is...", options: ["Any operation", "Commutative and associative (e.g. sum)", "Only average", "Only string concatenation"], answer: 1, explain: "Combiners run locally and partially; they're only correct for commutative/associative ops like sum, count, max — not average." },
    { q: "Why do reducers often appear 'stuck at 33%'?", options: ["A bug in Hadoop", "Sort/reduce can't start until all mappers finish", "The network is down", "Too many reducers"], answer: 1, explain: "Shuffle (0-33%) can overlap with running maps, but sort and reduce can only begin once every mapper is done." },
    { q: "What does the default HashPartitioner compute?", options: ["key.length() % numReducers", "(key.hashCode() & MAX) % numReducers", "random reducer per key", "value.hashCode() % numMappers"], answer: 1, explain: "It routes keys by (key.hashCode() & Integer.MAX_VALUE) % numReducers so all values for a key reach the same reducer." },
    { q: "When should speculative execution be disabled?", options: ["For all jobs", "For tasks with side-effects like external DB writes", "For map-only jobs", "Never"], answer: 1, explain: "Duplicate task copies would perform side-effects twice, so disable speculation for tasks that write to external systems." },
    { q: "What does 0 reducers produce?", options: ["An error", "A map-only job with output written straight to HDFS", "Infinite reducers", "Only combiner output"], answer: 1, explain: "Setting mapreduce.job.reduces=0 skips shuffle/sort/reduce; map output goes directly to HDFS." },
    { q: "The distributed cache is primarily used to...", options: ["Cache reducer output", "Ship large read-only files to every node before tasks run", "Store HDFS blocks", "Speed up the NameNode"], answer: 1, explain: "It distributes read-only files (jars, lookup tables) once per job to each node — the basis of map-side joins." },
    { q: "Which is the single biggest reason Spark replaced MapReduce for many workloads?", options: ["Spark uses SQL", "MR writes intermediate data to disk between every stage", "MR has no fault tolerance", "Spark needs no cluster"], answer: 1, explain: "MR materializes intermediates to disk (HDFS) each stage; Spark keeps them in memory via a DAG, a huge win for iterative jobs." },
    { q: "For joining a 2TB fact table with a 50MB dimension table, best approach is...", options: ["Reduce-side join", "Map-side join broadcasting the small table via the cache", "A Cartesian product", "No join is possible"], answer: 1, explain: "The small side fits in memory, so broadcast it via the distributed cache and join in the mapper — no shuffle needed." },
    { q: "What is the default InputFormat?", options: ["KeyValueTextInputFormat", "SequenceFileInputFormat", "TextInputFormat", "NLineInputFormat"], answer: 2, explain: "TextInputFormat is the default; its LineRecordReader gives key=byte offset, value=line." },
    { q: "Which parameter controls when reducers start shuffling?", options: ["mapreduce.job.reduces", "mapreduce.job.reduce.slowstart.completedmaps", "mapreduce.map.memory.mb", "dfs.blocksize"], answer: 1, explain: "It sets the fraction of maps that must complete before reducers begin shuffling (0.0-1.0; ~0.8 on busy clusters)." },
    { q: "Where is intermediate mapper output stored?", options: ["On HDFS with 3x replication", "On the local disk of the mapper node", "In the NameNode's memory", "In the distributed cache"], answer: 1, explain: "Map output is written to the mapper's local disk (not HDFS) and cleaned up after the job completes." },
    { q: "A task that fails repeatedly beyond the retry limit will...", options: ["Kill the whole job immediately", "Be restarted on another node/TaskTracker", "Be silently ignored", "Corrupt HDFS"], answer: 1, explain: "The framework restarts a failed task on another node up to a limit; only after exceeding it does the job fail." }
  ],
  qa: [
    { level: "basic", q: "What is MapReduce?", a: "A programming model and execution engine for processing large datasets in parallel across a cluster, expressed as a map function (transform records into intermediate key-value pairs) and a reduce function (aggregate values by key). Hadoop handles splitting, scheduling, shuffle, sort and fault tolerance." },
    { level: "basic", q: "What are the three primary phases of a reducer?", a: "Shuffle → Sort → Reduce." },
    { level: "basic", q: "What are the mapper and reducer parameter types in WordCount?", a: "Mapper: input LongWritable, Text → intermediate output Text, IntWritable. Reducer: input Text, IntWritable → final output Text, IntWritable." },
    { level: "basic", q: "What is a RecordReader?", a: "It reads key/value pairs from an InputSplit, converting the byte-oriented view into a record-oriented view for the mapper. Default is LineRecordReader (key = byte offset, value = line)." },
    { level: "basic", q: "Where is mapper output stored?", a: "On the local disk of the mapper node (not HDFS). The intermediate data is cleaned up automatically once the job completes." },
    { level: "basic", q: "Must MapReduce jobs be written in Java?", a: "No. Via the Hadoop Streaming API you can write mappers/reducers in Python, Ruby, Perl, R, Awk or any language reading stdin and writing stdout." },
    { level: "basic", q: "What is an IdentityMapper / IdentityReducer?", a: "The default classes used when none are specified. IdentityMapper passes input straight through; IdentityReducer writes input key-value pairs to output unchanged." },
    { level: "intermediate", q: "What is the difference between a split and a block?", a: "A split is a logical piece of data — a pointer (file, offset, length) with no data, fed to one mapper. A block is a physical 128MB chunk of a file on HDFS, replicated 3x. A record may span two blocks; splits guarantee record integrity." },
    { level: "intermediate", q: "How does Hadoop handle a record split across two blocks?", a: "MapReduce works on logical splits, not physical blocks. The RecordReader on block-1 reads past its split boundary to finish the last partial line; the RecordReader on block-2 skips its first partial line and starts at the next full record. So each record is processed by exactly one mapper." },
    { level: "intermediate", q: "What is the difference between a combiner and a reducer?", a: "A combiner is a mini-reducer running locally on ONE mapper's output to cut network traffic. Its I/O types must match the mapper's output types, it's valid only for commutative/associative ops, and it may not run. A reducer runs after shuffle and receives data from MANY mappers." },
    { level: "intermediate", q: "How do you set the number of reducers, and what does 0 mean?", a: "The job sets it via mapreduce.job.reduces (mapred.reduce.tasks; PARALLEL in Pig). Setting it to 0 produces a map-only job — output goes straight to HDFS with no shuffle/sort/reduce." },
    { level: "intermediate", q: "What is a partitioner and what is the default?", a: "It decides which reducer receives each key, ensuring even distribution and that all values for a key go to the same reducer. Default is HashPartitioner: (key.hashCode() & MAX) % numReducers." },
    { level: "intermediate", q: "When should you use a combiner?", a: "When the map phase emits many records with repeated keys and the aggregation is commutative/associative (sum, count, max). Don't use it for non-associative ops like average." },
    { level: "intermediate", q: "How do you make an input file non-splittable (one mapper per file)?", a: "Use an InputFormat whose isSplitable() returns false, and implement a RecordReader that returns the entire file content instead of the default line-by-line LineRecordReader." },
    { level: "advanced", q: "When do reduce tasks start and why do reducers 'stick at 33%'?", a: "Shuffle (data copy) can start while mappers run, but sort and reduce can't begin until all mappers finish — so the reducer sits at ~33% waiting. Control shuffle start with mapreduce.job.reduce.slowstart.completedmaps (0.0 immediate, 1.0 after all maps; ~0.8 on shared clusters)." },
    { level: "advanced", q: "Explain secondary sort and the GroupingComparator.", a: "Values within a key aren't sorted by default. To sort by value, emit a composite key (natural key + sort field), partition by the natural key, sort by the composite key, then use a custom GroupingComparator that groups by the natural key only — so the reducer sees all values for a key together, in sorted order.", code: { lang: "java", src: "public class YMGroupingComparator extends WritableComparator {\n  public YMGroupingComparator(){ super(TemperaturePair.class,true); }\n  public int compare(WritableComparable a, WritableComparable b){\n    return ((TemperaturePair)a).getYearMonth()\n           .compareTo(((TemperaturePair)b).getYearMonth());\n  }\n}" } },
    { level: "advanced", q: "How do you chain multiple MapReduce jobs with dependencies?", a: "(1) Sequentially — feed job1's output path as job2's input. (2) With JobControl — add jobs, declare job2.addDependingJob(job1), then jc.run(). (3) For Map+|Reduce|Map* shapes use ChainMapper/ChainReducer. Delete intermediate data with FileSystem.delete(path, true)." },
    { level: "advanced", q: "What is speculative execution and when do you disable it?", a: "The framework launches a duplicate of a slow (straggler) task on another node and keeps whichever finishes first. Disable it for tasks with side-effects (e.g. external DB writes) since duplicates would perform the side-effect twice." },
    { level: "advanced", q: "How do you fix 'Container is running beyond memory limits'?", a: "Raise the YARN container size and keep the JVM heap below it: e.g. mapreduce.map.memory.mb=4096 with mapreduce.map.java.opts=-Xmx3072m (8192 / -Xmx6144m for reduce). The heap must sit inside the YARN-allocated container.", code: { lang: "properties", src: "mapreduce.map.memory.mb=4096\nmapreduce.map.java.opts=-Xmx3072m\nmapreduce.reduce.memory.mb=8192\nmapreduce.reduce.java.opts=-Xmx6144m" } },
    { level: "advanced", q: "How do you get the input file name inside a mapper?", a: "Cast the input split to FileSplit: Path p = ((FileSplit) context.getInputSplit()).getPath(); then p.toString() for the path or p.getName() for the file name." },
    { level: "advanced", q: "How do you improve MapReduce job performance?", a: "If tasks run <30-40s, reduce task count (bigger blocks/splits, 256-512MB for >1TB inputs); set reducers ≈ reduce slots; compress intermediate data; add a valid combiner; use the smallest correct Writable types; reuse Writable objects; and profile." },
    { level: "scenario", q: "A job grabbed all reduce slots and blocks other jobs while only copying data. What do you do?", a: "Raise mapreduce.job.reduce.slowstart.completedmaps toward ~0.8-0.9 so reducers don't launch until most maps finish, and switch from FIFO to the Fair or Capacity scheduler with per-queue max-task limits so no single job monopolises the cluster." },
    { level: "scenario", q: "A task must write to an external DB, but the framework assumes no side-effects. How do you make this safe?", a: "Disable speculative execution so a task isn't run twice; bound concurrent writers with a ZooKeeper lock or a scheduler queue with a max-tasks limit; and ideally make the writes idempotent so retries are harmless." },
    { level: "scenario", q: "Your MR job's shuffle is saturating the network. How do you cut shuffle volume?", a: "Add a combiner to pre-aggregate map output locally, compress intermediate map output, choose a balanced partitioner, and filter/project early in the mapper to emit less data." },
    { level: "scenario", q: "Join a 2TB fact table with a 50MB dimension table — map-side or reduce-side?", a: "Map-side join: broadcast the 50MB dimension via the distributed cache, load it into a hash map in each mapper's setup(), and enrich fact rows with no shuffle. Reduce-side would needlessly shuffle both tables." },
    { level: "scenario", q: "How do you merge all reduce output files into one file?", a: "Delegate the merge to Hadoop: hadoop fs -getmerge /output/dir/on/hdfs /desired/local/output/file.txt. This concatenates all part-r-nnnnn files into a single local file." }
  ],
  scenarios: [
    {
      title: "Nightly log aggregation: Kafka → HDFS → MapReduce → Hive",
      problem: "Web clickstream lands in Kafka; you need daily per-URL hit counts queryable in Hive by analysts.",
      solution: "A Kafka→HDFS sink (Kafka Connect / Flume) writes raw JSON logs to /raw/dt=YYYY-MM-DD/. A MapReduce job parses each line (map emits (url,1)), a combiner pre-sums per mapper, and the reducer writes (url,count) to /agg/dt=.../part-r-*. An ADD PARTITION exposes the folder as a Hive table for SQL queries. Airflow schedules it daily with a sensor on the raw partition.",
      stack: ["Kafka", "HDFS", "MapReduce", "Hive", "Airflow"]
    },
    {
      title: "Reduce-side join of orders + customers",
      problem: "Join a 3TB orders file with a 1TB customers file on customer_id — both too big to broadcast.",
      solution: "Both mappers emit (customer_id, taggedRecord) where the tag marks 'order' vs 'customer'. A custom partitioner/grouping sends all records for a customer_id to the same reducer; secondary sort ensures the customer row arrives before its orders. The reducer buffers the customer row and streams orders against it, emitting joined output.",
      stack: ["MapReduce", "HDFS"]
    },
    {
      title: "RDBMS ingest then heavy aggregation: Sqoop → MapReduce",
      problem: "Compute yearly interest across every account in an Oracle warehouse.",
      solution: "Sqoop imports the accounts table into HDFS (Sqoop itself runs as a map-only MR job, parallelised by --split-by). A MapReduce job then computes interest: map emits (branch_id, interest), a combiner pre-sums, the reducer totals per branch. This is the canonical 'single big aggregation over a huge immutable dataset' case where MR shines.",
      stack: ["Sqoop", "MapReduce", "HDFS"]
    },
    {
      title: "Migrating an iterative MR pipeline to Spark",
      problem: "A 6-stage MR chain for a recommendation model re-reads/re-writes HDFS between every stage and takes hours.",
      solution: "Re-implement as a single Spark application: Spark builds a DAG and keeps intermediate results in memory (RDD/DataFrame), only spilling under pressure — eliminating the HDFS round-trips between stages. Iterative parts cache() the working set, typically yielding 10-100x speedups. Keep MR for one-pass batch jobs where its stability still wins.",
      stack: ["MapReduce", "Spark", "HDFS", "YARN"]
    }
  ]
});
