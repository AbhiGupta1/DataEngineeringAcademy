# Hadoop MapReduce — Complete Study Guide

## Overview

**MapReduce** is a programming model — and the execution engine that implements it — for processing and generating **very large data sets** with a **parallel, distributed algorithm on a cluster**. It was introduced by Google (2004) and open-sourced as part of Apache Hadoop, where it runs on top of **HDFS** (storage) and **YARN** (resource management, since Hadoop 2.x).

The core idea is deceptively simple: express a computation as two functions —

- **`map(k1, v1) → list(k2, v2)`** — transform each input record into zero or more intermediate key-value pairs.
- **`reduce(k2, list(v2)) → list(k3, v3)`** — aggregate all values that share the same intermediate key.

The framework handles everything hard: splitting the input, scheduling tasks near the data, moving map output to reducers (**shuffle**), sorting keys, retrying failed tasks, and writing results back to HDFS. You write two functions; Hadoop parallelises them across thousands of nodes.

**Where it fits in a data pipeline**
- Batch ETL and log processing (parse → transform → aggregate).
- Building inverted indexes (the original Google use case — the search index).
- One-pass aggregations over huge, immutable datasets: "sum of interest across all bank accounts", "audit all transactions from the past year".
- The execution layer beneath higher-level tools: **Hive** (SQL→MR), **Pig** (scripts→MR), **Sqoop** (import/export as map-only jobs).

**When to use**
- Data is far larger than memory and lives on HDFS.
- The job is a **single pass** (or a short chain) of map + aggregate.
- You want fault tolerance and horizontal scale over raw speed.

**When NOT to use**
- **Iterative algorithms** (ML training, graph algorithms, PageRank) — every iteration re-reads/re-writes HDFS. Use **Spark** instead.
- **Low-latency / interactive** queries — MR startup + disk I/O makes sub-second impossible. Use Spark, Presto/Trino, or Impala.
- Small data — the framework overhead dwarfs the work.

> This is the central reason MapReduce **gave way to Spark**: MR materialises intermediate results to **disk between every stage**, while Spark keeps them in memory (RDDs/DAG). More on this in the comparison section.

---

## Core Concepts

### The end-to-end key-value flow

```
Input file(s) on HDFS
        │
   InputFormat.getSplits()      → logical InputSplits (pointers, not data)
        │
   RecordReader                 → (k1, v1) records, e.g. (byteOffset, lineText)
        │
   ┌────────────┐
   │  map()     │  emits (k2, v2), e.g. ("word", 1)
   └────────────┘
        │
   Combiner (optional)          → local mini-reduce, e.g. ("word", 5)
        │
   Partitioner                  → decides which reducer each key goes to
        │
   ==== SHUFFLE (map→reduce data transfer over network) ====
        │
   Sort / merge                 → keys sorted, values grouped per key
        │
   ┌────────────┐
   │ reduce()   │  gets (k2, list(v2)) → emits (k3, v3)
   └────────────┘
        │
   OutputFormat / RecordWriter  → part-r-nnnnn files on HDFS
```

### Phases explained

| Phase | What it does | Key facts |
|---|---|---|
| **Input Split** | `InputFormat` divides input into **logical** splits, one per map task | A split is a **pointer** (file, offset, length) — it holds no data. Splits ≠ HDFS blocks. Number of splits = number of mappers. |
| **RecordReader** | Converts the byte-oriented split into record-oriented `(key, value)` pairs for the mapper | Default is `LineRecordReader` (key = byte offset, value = line). Responsible for honoring **record boundaries** across block edges. |
| **Map** | Runs your `map()` on each record, emits intermediate `(k2, v2)` | Output is written to the mapper's **local disk** (not HDFS), in a circular buffer that spills + sorts. |
| **Combiner** | Optional "mini-reducer" that aggregates map output **locally**, before shuffle | Reduces network traffic. Input/output types must match the mapper's output types. Only safe for **commutative + associative** ops (sum, max, count — not average). Execution is **not guaranteed**. |
| **Partitioner** | Decides which reducer each key goes to | Default: `HashPartitioner` → `(key.hashCode() & Integer.MAX_VALUE) % numReducers`. Ensures all values for a key land on the same reducer. Override for custom routing / secondary sort. |
| **Shuffle** | Transfers map output from mappers to reducers over the network | Can start **before all maps finish** (data transfer only). Often the network bottleneck. |
| **Sort** | Framework sorts intermediate keys before reduce | Keys are sorted; **values within a key are NOT** sorted (use secondary sort for that). |
| **Reduce** | Runs your `reduce()` on each `(key, list(values))` group | Only starts sort/reduce after **all** mappers finish. Output written to HDFS. |
| **Output** | `OutputFormat` + `RecordWriter` write final results | One `part-r-nnnnn` file per reducer (nnnnn = partition id). Default `TextOutputFormat`. |

### Splits vs Blocks — the classic distinction

- **HDFS Block** = a *physical* chunk of a file (default 128 MB), replicated 3×, stored on DataNodes. HDFS has **no awareness** of record content.
- **MapReduce Split** = a *logical* view of the data — just a pointer (file + offset + length), containing no data itself.

A single record can **start in block-a and end in block-b**. MapReduce never works on physical blocks; it works on logical splits. When the job client computes splits, it figures out where the first whole record in a block begins and where the last record ends. The `RecordReader` then handles the boundary: the mapper on block-1 reads past its split end to finish the last (partial) line, and the mapper on block-2 **skips its first partial line** (it starts after the first newline). This guarantees **every record is processed by exactly one mapper**.

### Reducer's 3 sub-phases and the "stuck at 33%" mystery

The reduce phase is **shuffle → sort → reduce**, and the reducer's progress bar maps to them:

- **0–33 %** = shuffle (copying map output; can overlap with running maps)
- **34–66 %** = sort/merge
- **67–100 %** = your `reduce()` logic

Reducers appear **"stuck at 33 %"** because shuffle can begin early but **sort/reduce cannot start until every mapper is done**. Control when shuffle begins with `mapreduce.job.reduce.slowstart.completedmaps` (old name `mapred.reduce.slowstart.completed.maps`): `1.0` = wait for all maps; `0.05` (default) = start almost immediately; `~0.8` recommended on busy shared clusters so reducers don't hog slots while merely copying.

### Number of mappers and reducers

- **Mappers**: driven by the **number of input splits** — one map task per split. You don't set it directly; influence it via `InputFormat`, block size, and `mapreduce.input.fileinputformat.split.minsize / maxsize`. Rule of thumb: if each task runs < 30–40 s, you have too many — increase block/split size (e.g. 256 MB or 512 MB for >1 TB inputs).
- **Reducers**: **set by the job** via `mapreduce.job.reduces` (`mapred.reduce.tasks`; `PARALLEL` keyword in Pig). Rule of thumb: equal to or slightly less than the number of reduce slots in the cluster. `0` reducers = **map-only** job (output goes straight to HDFS, no shuffle).

### Speculative execution & stragglers

A **straggler** is a map/reduce task that runs unusually slowly (bad disk, hot node, skewed data). **Speculative execution** launches a **duplicate copy** of a slow task on another node; whichever finishes first wins, the other is killed. It trades extra cluster resources for lower tail latency. **Disable it** for tasks with **side-effects** (e.g. writing to an external DB), because two copies would double-write.

### Data locality

The scheduler tries to run each map task on the node that already holds a **local replica** of its input block — "move the computation to the data, not the data to the computation." Locality preference: **node-local → rack-local → off-rack**. This is why HDFS block placement and MR scheduling are co-designed.

### Counters

Built-in and custom **counters** are cluster-wide aggregated statistics reported per job — e.g. records read, bytes written, bad/skipped records, or your own `context.getCounter(GROUP, NAME).increment(1)`. They are the standard way to gather lightweight metrics and validate correctness without a second job.

### Distributed cache

The **distributed cache** ships large **read-only** files (jars, lookup tables, config, native libs) to every node **before** any task runs. Files are copied **once per job** from a URL to the slave node and must not be modified by the app. This is the mechanism behind **map-side joins** (broadcast the small side to every mapper).

---

## Architecture

MapReduce on Hadoop 2.x/3.x runs on **YARN**:

```
                         ┌──────────────────────────┐
        client submits → │  ResourceManager (YARN)  │  (cluster-wide scheduler)
                         └────────────┬─────────────┘
                                      │ allocates containers
             ┌────────────────────────┼────────────────────────┐
             ▼                        ▼                         ▼
   ┌───────────────┐        ┌───────────────┐         ┌───────────────┐
   │  NodeManager  │        │  NodeManager  │         │  NodeManager  │
   │  ┌─────────┐  │        │  ┌─────────┐  │         │  ┌─────────┐  │
   │  │AppMaster│  │        │  │ Map     │  │         │  │ Reduce  │  │
   │  │(per job)│  │        │  │ task    │  │         │  │ task    │  │
   │  └─────────┘  │        │  └────┬────┘  │         │  └────▲────┘  │
   └───────────────┘        └───────┼───────┘         └───────┼───────┘
                                    │  local disk (spill)     │
                                    └────── shuffle over ─────┘
                                            the network
   ── data sits on HDFS DataNodes; map tasks are scheduled for data locality ──
```

- **ResourceManager (RM)** — global scheduler; hands out **containers** (CPU + memory).
- **ApplicationMaster (AM)** — one per job; negotiates containers from RM, launches/monitors map & reduce tasks, handles retries and speculative execution.
- **NodeManager (NM)** — per-node agent; launches containers, monitors resource usage, kills containers that exceed limits.
- **Container** — a bounded slice of RAM/CPU on a node in which one task's JVM runs.

> **Legacy (Hadoop 1.x)** terms you'll still see in interviews: **JobTracker** (≈ RM + AM) and **TaskTracker** (≈ NM). "Task slots" (`mapred.tasktracker.map.tasks.maximum`, default 2) were the pre-YARN way to cap concurrency.

**Memory tuning** — the "Container is running beyond memory limits" error means a task exceeded its YARN allocation. Give containers headroom and keep the JVM heap **below** the container size:

```
mapreduce.map.memory.mb       = 4096      # YARN container for map
mapreduce.reduce.memory.mb    = 8192      # YARN container for reduce
mapreduce.map.java.opts       = -Xmx3072m # heap < container
mapreduce.reduce.java.opts    = -Xmx6144m
```

**Task/job lifecycle**: a **Job** is broken into many **Tasks**; each **TaskInstance** runs in its **own JVM process**. If a task fails more than the allowed limit, the AM **restarts it on another node**. If a DataNode fails mid-write, HDFS opens a new replication pipeline with the remaining DataNodes and the NameNode re-replicates the under-replicated block asynchronously.

---

## Hands-on / Commands / Code

### Classic WordCount (Java, new `mapreduce` API)

```java
import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class WordCount {

  // (byteOffset, line)  ->  (word, 1)
  public static class TokenizerMapper
      extends Mapper<LongWritable, Text, Text, IntWritable> {
    private final static IntWritable ONE = new IntWritable(1);
    private final Text word = new Text();

    @Override
    public void map(LongWritable key, Text value, Context context)
        throws IOException, InterruptedException {
      for (String token : value.toString().toLowerCase().split("\\W+")) {
        if (token.isEmpty()) continue;
        word.set(token);
        context.write(word, ONE);           // emit (word, 1)
      }
    }
  }

  // (word, [1,1,1,...])  ->  (word, sum)
  public static class SumReducer
      extends Reducer<Text, IntWritable, Text, IntWritable> {
    private final IntWritable result = new IntWritable();

    @Override
    public void reduce(Text key, Iterable<IntWritable> values, Context context)
        throws IOException, InterruptedException {
      int sum = 0;
      for (IntWritable v : values) sum += v.get();
      result.set(sum);
      context.write(key, result);           // emit (word, total)
    }
  }

  public static void main(String[] args) throws Exception {
    Configuration conf = new Configuration();
    Job job = Job.getInstance(conf, "word count");
    job.setJarByClass(WordCount.class);
    job.setMapperClass(TokenizerMapper.class);
    job.setCombinerClass(SumReducer.class);   // sum is commutative+associative → safe combiner
    job.setReducerClass(SumReducer.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(IntWritable.class);
    FileInputFormat.addInputPath(job, new Path(args[0]));
    FileOutputFormat.setOutputPath(job, new Path(args[1]));
    System.exit(job.waitForCompletion(true) ? 0 : 1);
  }
}
```

### Same logic via Hadoop Streaming (Python — any language works)

```python
# mapper.py
import sys
for line in sys.stdin:
    for word in line.lower().split():
        print(f"{word}\t1")
```
```python
# reducer.py  (input arrives sorted by key)
import sys
current, total = None, 0
for line in sys.stdin:
    word, count = line.rstrip("\n").split("\t")
    if word != current:
        if current is not None:
            print(f"{current}\t{total}")
        current, total = word, 0
    total += int(count)
if current is not None:
    print(f"{current}\t{total}")
```

### Running & operating jobs

```bash
# Run the compiled Java job
hadoop jar wordcount.jar WordCount /input/text /output/wc

# Run a Streaming job in Python
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \
  -files mapper.py,reducer.py \
  -mapper "python mapper.py" -reducer "python reducer.py" \
  -input /input/text -output /output/wc

# Merge all part-r-* reduce outputs into one local file
hadoop fs -getmerge /output/wc /home/me/wordcount.txt

# Gracefully kill a running job
hadoop job -kill job_1699999999999_0007

# Set the number of reducers for a job
-D mapreduce.job.reduces=8
```

### Secondary sort — custom GroupingComparator

To sort *values* within a key (e.g. temperatures within a year-month), you build a **composite key**, a custom `Partitioner`, and a `GroupingComparator` that groups by the **natural key** only:

```java
public class YearMonthGroupingComparator extends WritableComparator {
    public YearMonthGroupingComparator() {
        super(TemperaturePair.class, true);
    }
    @Override
    public int compare(WritableComparable tp1, WritableComparable tp2) {
        TemperaturePair a = (TemperaturePair) tp1;
        TemperaturePair b = (TemperaturePair) tp2;
        return a.getYearMonth().compareTo(b.getYearMonth());
    }
}
// Result: part-r-00000 -> 190101 -206 / 190102 -333 / 190103 -272 ...
```

### Chaining multiple MR jobs

```java
// Job dependency via JobControl: job2 runs only after job1 succeeds
Job job1 = new Job(jobconf1);
Job job2 = new Job(jobconf2);
JobControl jc = new JobControl("chain");
jc.addJob(job1);
jc.addJob(job2);
job2.addDependingJob(job1);   // output of job1 = input of job2
jc.run();
// Clean up intermediate data yourself:
FileSystem.get(conf).delete(new Path("/tmp/intermediate"), true);
```

---

## Q&A

### Basic

**Q: What is MapReduce?**
A: A programming model and execution engine for processing large data sets in parallel across a cluster, expressed as a `map` function (transform records into intermediate key-value pairs) and a `reduce` function (aggregate values by key). Hadoop handles splitting, scheduling, shuffle, sort, and fault tolerance.

**Q: What is the default input format and default key type in MapReduce?**
A: The default `InputFormat` is `TextInputFormat`; the default input type is **Text**. Its `LineRecordReader` gives key = byte offset (`LongWritable`), value = the line (`Text`).

**Q: What are the basic parameter types of the WordCount mapper and reducer?**
A: Mapper: input `LongWritable, Text` → intermediate output `Text, IntWritable`. Reducer: input `Text, IntWritable` (the intermediate output) → final output `Text, IntWritable`.

**Q: Where is mapper output stored?**
A: On the **local disk** of the mapper node (not HDFS), as intermediate key-value data. The location is set by the Hadoop admin, and it is cleaned up automatically once the job completes.

**Q: What are the three primary phases of a reducer?**
A: **Shuffle → Sort → Reduce.**

**Q: What is a RecordReader?**
A: It reads key/value pairs from an `InputSplit`, converting the byte-oriented view into a record-oriented view for the mapper. Default is `LineRecordReader`.

**Q: What is an IdentityMapper / IdentityReducer?**
A: The default classes used when you don't specify your own. `IdentityMapper` passes input straight through; `IdentityReducer` writes input key-value pairs to output unchanged.

**Q: Must MapReduce jobs be written in Java?**
A: No. Via the **Hadoop Streaming API** you can write mappers/reducers in Python, Ruby, Perl, R, Awk, or any language that reads stdin and writes stdout.

### Intermediate

**Q: What is the difference between a MapReduce split and an HDFS block?**
A: A **split** is a *logical* piece of data — just a pointer (file, offset, length) with no data itself, fed to one mapper. A **block** is a *physical* chunk of a file on HDFS (default 128 MB, replicated 3×). A record may span two blocks; splits are what guarantee record integrity.

**Q: How does Hadoop handle a record split across two blocks?**
A: MapReduce works on logical splits, not physical blocks. The `RecordReader` for block-1 reads past its split boundary to finish the last partial line; the `RecordReader` for block-2 skips its first (partial) line and starts at the next full record. Result: each record is processed by exactly one mapper.

**Q: What is the difference between a combiner and a reducer?**
A: A combiner is a "mini-reducer" that runs **locally on a single mapper's output** to cut network traffic. Constraints: its input/output key-value types must match the mapper's output types; it's only valid for **commutative/associative** operations; and its execution is **not guaranteed**. A reducer runs after shuffle and receives data from **multiple** mappers.

**Q: How is the number of mappers determined? Can you set it?**
A: One map task per **input split**, so the number of mappers equals the number of splits. You don't set it directly — you influence it via block size and `split.minsize`/`split.maxsize`. (Legacy: cap per-job with `mapreduce.jobtracker.maxtasks.perjob`, default `-1` = unlimited.)

**Q: How do you set the number of reducers?**
A: The job sets it via `mapreduce.job.reduces` (`mapred.reduce.tasks`); in Pig use `PARALLEL`. Setting it to `0` produces a map-only job.

**Q: What is a partitioner and what is the default?**
A: The partitioner decides which reducer receives each key, ensuring even distribution and that all values for a key go to the same reducer. Default is `HashPartitioner` (`key.hashCode() % numReducers`). You can override it for custom routing or secondary sort.

**Q: What does the distributed cache do?**
A: It distributes large **read-only** files (jars, lookup tables, config) needed by tasks to each node **before** tasks run — copied once per job. It underpins **map-side joins** (broadcasting a small table to every mapper).

**Q: When should you use a combiner?**
A: When the map phase emits many records with repeated keys and the aggregation is commutative/associative (sum, count, max) — it aggregates locally, reducing shuffle volume. Don't use it for non-associative ops like average.

**Q: How do you make a whole input file go to a single mapper (non-splittable)?**
A: Use an `InputFormat` whose `isSplitable()` returns `false`, and implement a `RecordReader` that returns the entire file content (rather than the default line-by-line `LineRecordReader`).

### Advanced

**Q: When do reduce tasks start, and why do reducers get "stuck at 33 %"?**
A: Shuffle (data copy) can start while mappers are still running, but **sort and reduce can't start until all mappers finish** — so the reducer sits at ~33 % waiting. Control shuffle start with `mapreduce.job.reduce.slowstart.completedmaps` (0.0 = immediately, 1.0 = after all maps; ~0.8 recommended on shared clusters). Starting early spreads network load; starting late avoids hogging reduce slots.

**Q: Explain secondary sort and the GroupingComparator.**
A: Values within a key are not sorted by default. To sort by value, emit a **composite key** (natural key + sort field), partition by the natural key, sort by the composite key, then use a custom **GroupingComparator** that groups records by the natural key only — so the reducer sees all values for a natural key together, in sorted order.

**Q: How do you chain multiple MapReduce jobs with dependencies?**
A: (1) Sequentially — run `job1`, then feed its output path as `job2`'s input path. (2) With `JobControl` — add jobs, declare `job2.addDependingJob(job1)`, then `jc.run()`. (3) For `Map+ | Reduce | Map*` shapes, use `ChainMapper`/`ChainReducer`. Delete intermediate data with `FileSystem.delete(path, true)`.

**Q: What is speculative execution and when should you disable it?**
A: The framework launches a duplicate of a slow (straggler) task on another node and keeps whichever finishes first. Disable it for tasks with **side-effects** (e.g. external DB writes), since duplicate copies would perform the side-effect twice.

**Q: How do you handle "Container is running beyond memory limits"?**
A: Raise the YARN container size and keep the JVM heap below it: e.g. `mapreduce.map.memory.mb=4096` with `mapreduce.map.java.opts=-Xmx3072m` (and `8192` / `-Xmx6144m` for reduce). The heap must sit inside the container YARN allocated.

**Q: What is an OutputCommitter?**
A: It manages the commit protocol of a job/task. `FileOutputCommitter` (the default) creates a temporary output dir, sets up per-task temp output, decides whether a task needs commit, applies it, and cleans up temp dirs on completion (JobSetup / JobCleanup / TaskCleanup).

**Q: How do you get the input file name inside a mapper?**
A: `Path p = ((FileSplit) context.getInputSplit()).getPath();` then `p.toString()` for the path or `p.getName()` for the file name.

**Q: How do you rename output from `part-00000` to a custom name?**
A: Subclass the `OutputFormat` (e.g. extend `TextOutputFormat` or use `MultipleOutputs`) and override the methods that produce file names.

**Q: How do you improve MapReduce job performance?**
A: If tasks run < 30–40 s, reduce the number of tasks (bigger blocks/splits, e.g. 256–512 MB for >1 TB inputs); set reducers ≈ reduce slots; **compress intermediate data**; add a combiner where valid; use the smallest correct Writable types (IntWritable vs LongWritable); reuse Writable objects; and profile.

### Scenario-based

**Q: A job grabbed all reduce slots and is blocking other jobs while only copying data. What do you do?**
A: Raise `mapreduce.job.reduce.slowstart.completedmaps` toward ~0.8–0.9 so reducers don't launch until most maps finish, and switch from the FIFO scheduler to the **Fair** or **Capacity** scheduler with per-queue max-task limits so no single job monopolises the cluster.

**Q: You must write to an external database from a task, but the framework assumes no side-effects. How do you make this safe?**
A: **Disable speculative execution** (so a task isn't run twice), and to bound concurrent writers use ZooKeeper as a distributed lock or a scheduler queue with a max-tasks-per-queue limit. Ideally make writes idempotent so retries are harmless.

**Q: Your MR job over 2 TB of logs finishes but the shuffle is saturating the network. How do you cut shuffle volume?**
A: Add a **combiner** to pre-aggregate map output locally, **compress** intermediate map output, choose a partitioner that balances keys, and reduce emitted data by filtering/projecting early in the mapper.

**Q: You need to join a 2 TB fact table with a 50 MB dimension table. Map-side or reduce-side join?**
A: **Map-side join** — broadcast the 50 MB dimension via the **distributed cache**, load it into a hash map in each mapper's `setup()`, and enrich fact rows with no shuffle. Reduce-side would needlessly shuffle both tables.

---

## Real-World Scenarios

### 1) Nightly log aggregation: Kafka → HDFS → MapReduce → Hive
**Problem:** Web clickstream lands in Kafka; you need daily per-URL hit counts queryable in Hive.
**Solution:** A Kafka→HDFS sink (Kafka Connect / Flume) writes raw JSON logs to `/raw/dt=YYYY-MM-DD/`. A MapReduce job parses each line (map emits `(url, 1)`), a combiner pre-sums per mapper, and the reducer writes `(url, count)` to `/agg/dt=.../part-r-*`. An `ADD PARTITION` in Hive exposes the folder as a table; analysts query with SQL. Orchestrated by Airflow with a daily schedule and a sensor on the raw partition.
**Stack:** Kafka, HDFS, MapReduce, Hive, Airflow

### 2) Reduce-side join of orders + customers
**Problem:** Join a 3 TB `orders` file with a 1 TB `customers` file on `customer_id` — both too big to broadcast.
**Solution:** A **reduce-side join**. Both mappers emit `(customer_id, taggedRecord)` where the tag marks "order" vs "customer". A custom partitioner/grouping sends all records for a `customer_id` to the same reducer; the reducer buffers the (single) customer row and streams orders against it, emitting the joined output. Secondary sort ensures the customer record arrives before its orders.
**Stack:** MapReduce, HDFS

### 3) RDBMS ingest then heavy aggregation: Sqoop → MapReduce → HDFS
**Problem:** Compute yearly interest across every account in an Oracle warehouse.
**Solution:** **Sqoop** imports the `accounts` table into HDFS (Sqoop itself runs as a **map-only** MR job, parallelised by `--split-by`). A MapReduce job then computes interest: map emits `(branch_id, interest)`, combiner pre-sums, reducer totals per branch. Output feeds a reporting layer. This is the canonical "single big aggregation over a huge immutable dataset" case where MR shines.
**Stack:** Sqoop, MapReduce, HDFS

### 4) Migrating an iterative MR pipeline to Spark
**Problem:** A 6-stage MR chain (Map1→Reduce1→…→Reduce3) for a recommendation model re-reads/re-writes HDFS between every stage and takes hours.
**Solution:** Re-implement as a single Spark application. Spark builds a **DAG** and keeps intermediate results **in memory** (RDD/DataFrame), only spilling to disk under memory pressure — eliminating the HDFS round-trips between stages. Iterative parts `cache()` the working set. Typical result: **10×–100× faster** for iterative workloads. Keep MR for the one-pass batch jobs where its simplicity and stability still win.
**Stack:** MapReduce (legacy), Spark, HDFS, YARN

---

## MapReduce vs Spark (and why Spark won)

| Dimension | MapReduce | Spark |
|---|---|---|
| Intermediate data | Written to **disk (HDFS)** between every map/reduce stage | Kept **in memory** (RDD/DataFrame), spills only if needed |
| Execution model | Rigid Map→Reduce; multi-step = chain of jobs | General **DAG** of transformations, lazily optimised |
| Iterative jobs (ML, graph) | Very slow — re-reads HDFS each iteration | Fast — cache the dataset in memory |
| Latency | High (JVM startup + disk I/O per stage) | Low; supports near-interactive queries |
| APIs | Low-level Java (or Streaming) | Rich: Scala/Java/Python/R, SQL, MLlib, GraphX, Structured Streaming |
| Fault tolerance | Re-run failed tasks (state on disk) | Recompute lost partitions from RDD **lineage** |
| Best fit | One-pass batch ETL, giant simple aggregations | Iterative analytics, ML, streaming, interactive SQL |

**The core reason:** MapReduce materialises intermediate output to disk after **every** stage. Disk I/O (and the network shuffle it feeds) dominates runtime, and iterative algorithms pay that cost on **every iteration**. Spark's in-memory DAG execution removes those round-trips, which is why it displaced MapReduce for most workloads — while MR remains the dependable engine underneath older Hive/Sqoop/Pig batch pipelines.

**Fork/Join vs Map/Reduce:** Fork/Join partitions a task recursively on a **single JVM** (great for multi-core, allows inter-fork communication). MapReduce does one big split with **no inter-split communication** until reduce, and is **massively scalable across a cluster**.

---

## Cheat Sheet

- **Model:** `map(k1,v1)→list(k2,v2)`; `reduce(k2,list(v2))→list(k3,v3)`.
- **Pipeline:** InputFormat → RecordReader → Map → Combiner → Partitioner → **Shuffle** → Sort → Reduce → OutputFormat.
- **Split ≠ Block:** split = logical pointer (no data); block = physical 128 MB chunk. Records may span blocks; RecordReader fixes boundaries.
- **# Mappers** = # input splits (not directly settable). **# Reducers** = `mapreduce.job.reduces` (job-set); `0` = map-only.
- **Combiner** = local mini-reducer; commutative/associative only; types must match mapper output; **not guaranteed** to run.
- **Partitioner** = routes keys to reducers; default `HashPartitioner` = `hash(key) % numReducers`.
- **Reducer phases** = Shuffle (0–33 %) → Sort (34–66 %) → Reduce (67–100 %); "stuck at 33 %" = waiting on maps.
- **Slow-start:** `mapreduce.job.reduce.slowstart.completedmaps` (0.0–1.0; ~0.8 on busy clusters).
- **Keys are sorted; values within a key are NOT** — use secondary sort (composite key + GroupingComparator).
- **Speculative execution:** duplicate slow "straggler" tasks; **disable for side-effecting tasks**.
- **Data locality:** node-local → rack-local → off-rack; move compute to data.
- **Distributed cache:** ship read-only files once per job → enables **map-side joins**.
- **Joins:** map-side (broadcast small table via cache, no shuffle) vs reduce-side (tag + shuffle both, join in reducer).
- **Memory error fix:** raise `mapreduce.{map,reduce}.memory.mb`; keep `-Xmx` heap below it.
- **Ops:** `hadoop jar job.jar Main /in /out` · `hadoop fs -getmerge /out local.txt` · `hadoop job -kill JOBID`.
- **Default InputFormat / type:** `TextInputFormat` / Text; default OutputFormat `TextOutputFormat` → `part-r-nnnnn`.
- **Avoid MR for:** iterative (ML/graph), low-latency, small data → use **Spark**. MR's Achilles heel = **disk I/O between stages**.
