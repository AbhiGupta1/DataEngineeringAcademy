# Apache Spark / PySpark — Complete Study Guide

## Overview

**Apache Spark** is a unified analytics engine for large-scale distributed data processing and machine learning. It is an open-source cluster-computing framework that handles both **batch** and **streaming** data. Spark was born out of the limitations of Hadoop MapReduce: MapReduce writes every intermediate result to disk, whereas Spark keeps intermediate computations **in-memory**, making it 10–100x faster for iterative and interactive workloads.

- **History:** Started by Matei Zaharia at UC Berkeley's AMPLab in 2009, open-sourced in 2010 (BSD), donated to the Apache Software Foundation in 2013, became a Top-Level Apache Project in 2014.
- **Where it fits in a pipeline:** Spark is the **compute / transformation** layer. It does *not* ship with its own storage or cluster manager — you plug in storage (HDFS, S3, ADLS, GCS, Cassandra) and a cluster manager (YARN, Mesos, Kubernetes, or Standalone). Typical pipeline: ingest (Kafka/Sqoop/Autoloader) → **Spark (clean + transform + join + aggregate)** → sink (Delta/Parquet/Hive/warehouse) → orchestrated by Airflow.
- **General-purpose:** In Hadoop you needed different tools for different jobs — PIG for cleaning, HIVE for querying, Sqoop for ingestion. Spark unifies all of this behind one API (Spark SQL / DataFrame API), so you learn one programming style for cleaning, querying, ETL, streaming, graph and ML.

**When to use Spark:** large volumes (GBs → PBs), ETL/ELT, iterative ML, joins/aggregations across big datasets, streaming pipelines, ad-hoc analytics over data lakes.

**When *not* to use Spark:** tiny datasets that fit on one machine (overhead dominates); low-latency single-record OLTP lookups / per-request key lookups for a website (use a key-value store / RDBMS); sub-millisecond latency requirements.

---

## Core Concepts

### The three APIs: RDD vs DataFrame vs Dataset

| Aspect | RDD | DataFrame | Dataset |
|---|---|---|---|
| Abstraction | Low-level distributed collection of objects | Distributed collection organized into **named columns** (like a table) | Strongly-typed DataFrame (`Dataset[T]`) |
| Schema | No schema | Schema-aware | Schema-aware + JVM type safety |
| Optimization | None (you control it) | **Catalyst** optimizer + **Tungsten** | Catalyst + Tungsten |
| Type safety | Compile-time (objects) | **Runtime** only | **Compile-time** |
| Serialization | Java serialization | Tungsten binary format (efficient) | Encoders (efficient) |
| Language | Scala/Java/Python/R | Scala/Java/Python/R | **Scala/Java only** (no Python) |
| Use when | You need fine-grained, low-level control / custom partitioning / unstructured data | Structured/semi-structured data, best default in Python | You want type safety on the JVM |

> **In PySpark, prefer DataFrames.** Datasets don't exist in Python. Drop to RDDs only for low-level control (custom partitioners, non-tabular data).

### RDD — Resilient Distributed Dataset

RDD is the fundamental building block:
- **Resilient** — fault-tolerant; can rebuild lost partitions using its **lineage graph**.
- **Distributed** — data is split into logical **partitions** spread across cluster nodes.
- **Dataset** — an immutable collection of partitioned records.

RDDs are **immutable** (never modified in place) and **lazily evaluated**. Two ways to create one: (1) parallelize an existing collection in the driver, or (2) reference an external dataset (HDFS, S3, etc.). Because RDDs are immutable and record their lineage, a lost partition (e.g. node failure) is recomputed by replaying only the transformations that produced it — this is how Spark achieves fault tolerance **without replication** (HDFS uses replication factor; RDD uses lineage).

### Transformations vs Actions

- **Transformations** produce a *new* RDD/DataFrame from an existing one and are **lazy** — nothing runs; Spark just appends to the execution plan (DAG). Examples: `map`, `filter`, `select`, `join`, `groupBy`, `union`.
- **Actions** trigger execution and return a value to the driver (or write to storage). Examples: `collect`, `count`, `show`, `reduce`, `take`, `write`, `saveAsTextFile`.

### Narrow vs Wide transformations

| Narrow | Wide |
|---|---|
| Each input partition contributes to **one** output partition | Input partitions contribute to **many** output partitions |
| **No shuffle** across the network | Requires **shuffle** (data moves across nodes) |
| One-to-one partition dependency | Many-to-many dependency |
| Fast, pipelined within a stage | Expensive; creates **stage boundaries** |
| `map`, `filter`, `union`, `withColumn`, `select` | `groupByKey`, `reduceByKey`, `join`, `distinct`, `repartition`, `orderBy` |

Wide transformations define **stage boundaries** in the DAG — each shuffle ends a stage and starts a new one.

### Lazy evaluation

Spark does **not** execute transformations immediately. It records them until an **action** is called. Then it builds the full DAG, lets **Catalyst** optimize it (predicate pushdown, column pruning, reordering), and only then executes. Benefit: if you load a 2 GB file and only ask for the first line, Spark won't read the whole file — it optimizes the plan end-to-end because it knows your intent in advance.

### DAG and Lineage

- **DAG (Directed Acyclic Graph):** the physical plan of stages and tasks that Spark executes. When an action fires, the DAG is submitted to the **DAGScheduler**, which splits it into stages (at shuffle boundaries), pipelines narrow operators into single stages, and hands stages to the **TaskScheduler**, which launches tasks via the cluster manager.
- **Lineage graph:** the logical dependency graph (bottom-to-top) recording how each RDD was derived; used to **recompute lost partitions**.

### Catalyst & Tungsten

- **Catalyst** is Spark SQL's extensible **query optimizer**. It transforms a logical plan → optimized logical plan → physical plans → selects the cheapest, applying rules like predicate pushdown, constant folding, column pruning, and join reordering.
- **Tungsten** is the execution backend focused on **CPU/memory efficiency**: off-heap memory management, cache-aware computation, and **whole-stage code generation** (compiles a whole stage into a single optimized JVM function). This is why DataFrames beat RDDs and why serialization uses the compact Tungsten binary format.

### Caching / Persistence

Persisting keeps a dataset in memory (and/or disk) so repeated actions reuse it instead of recomputing from source — often >10x faster for iterative jobs.

| `cache()` | `persist()` |
|---|---|
| Shortcut for `persist(MEMORY_AND_DISK)` (DataFrames; `MEMORY_ONLY` for RDDs) | Lets you pick a **storage level** |

Storage levels: `MEMORY_ONLY`, `MEMORY_ONLY_SER`, `MEMORY_AND_DISK`, `MEMORY_AND_DISK_SER`, `DISK_ONLY`, `*_2` (replicated). Always `unpersist()` when done to free memory.

### Partitioning, Shuffle, repartition vs coalesce

- A **shuffle** is the physical movement of data across the network to co-locate records (e.g. for a join or group-by). It is the single biggest performance cost in Spark (disk I/O + network + serialization). Default post-shuffle partitions: `spark.sql.shuffle.partitions` (200 by default — tune it!).
- **`repartition(n)`** — full shuffle to get **exactly n** roughly-equal partitions (can increase or decrease). Use to fix skew or increase parallelism.
- **`coalesce(n)`** — **minimizes** shuffle by merging existing partitions on each machine; only decreases partition count. Use before writing to reduce small-file counts.

### Joins

| Join strategy | When Spark picks it | Notes |
|---|---|---|
| **Broadcast Hash Join** | One side is small (< `spark.sql.autoBroadcastJoinThreshold`, default 10 MB) | Small table shipped to every executor → **no shuffle**. Force with `broadcast(df)`. |
| **Sort-Merge Join** | Both sides large | Both sides shuffled + sorted on the join key, then merged. Default for big-big joins. |
| **Shuffle Hash Join** | One side fits in memory per partition | Builds a hash table per partition after shuffle. |

**Data skew** in joins: one key has far more rows than others → one task runs forever. Fixes: **broadcast** the small side, enable **AQE skew join** handling (`spark.sql.adaptive.skewJoin.enabled`), or **salt** the skewed key (append a random suffix to spread it across partitions, join on the salted key, then aggregate away the salt).

### Adaptive Query Execution (AQE)

Since Spark 3.0, AQE (`spark.sql.adaptive.enabled=true`, on by default in 3.2+) re-optimizes the plan **at runtime** using actual shuffle statistics: it **coalesces** shuffle partitions, **converts** sort-merge joins to broadcast joins when a side turns out small, and **splits skewed** partitions automatically.

### Managed vs Unmanaged (External) tables

| Managed (Internal) | Unmanaged (External) |
|---|---|
| Spark manages **data + metadata** | Spark manages **only metadata**; you own the data location |
| Data lives in the Spark SQL warehouse dir | Data lives at a `LOCATION` you specify |
| `DROP TABLE` deletes **data + metadata** | `DROP TABLE` deletes **only metadata**; data remains |

### Views

- **Temporary view** (`createOrReplaceTempView`) — scoped to the current SparkSession, gone when the session ends.
- **Global temporary view** (`createOrReplaceGlobalTempView`) — visible to **all** sessions on the same application, accessed via the `global_temp` database, lives until the application terminates.

---

## Architecture

Spark uses a **master–slave** model. The **Driver** is the master; **Executors** are the workers.

```
                         ┌──────────────────────────────────────┐
                         │            DRIVER (Master)            │
   spark-submit  ─────▶  │  SparkSession / SparkContext          │
                         │  DAGScheduler → TaskScheduler         │
                         │  Block Manager, breaks job→stage→task │
                         └───────────────┬──────────────────────┘
                                         │ requests resources
                                         ▼
                         ┌──────────────────────────────────────┐
                         │       CLUSTER MANAGER                 │
                         │   (YARN / K8s / Mesos / Standalone)   │
                         │   allocates CPU + memory, launches    │
                         │   executors, handles fault tolerance  │
                         └───────┬───────────────────┬──────────┘
                                 │                   │
                     ┌───────────▼──────┐   ┌────────▼─────────┐
                     │  WORKER NODE      │   │  WORKER NODE     │
                     │  ┌─────────────┐  │   │  ┌────────────┐  │
                     │  │ EXECUTOR    │  │   │  │ EXECUTOR   │  │
                     │  │ Task Task   │  │   │  │ Task Task  │  │
                     │  │ Cache (RAM) │  │   │  │ Cache(RAM) │  │
                     │  └─────────────┘  │   │  └────────────┘  │
                     └───────────────────┘   └──────────────────┘
```

**Component roles**

- **Spark Application** — a program built with Spark APIs (a PySpark script, spark-shell session, etc.). Consists of one driver + N executors.
- **SparkSession / SparkContext** — the entry point. `SparkSession` is the unified higher-level entry point (Spark 2.0+) that wraps the old `SparkContext`, `SQLContext`, and `HiveContext`; it supports DataFrames. `SparkContext` is the lower-level connection to the cluster (needed for RDDs). Only **one** SparkContext per JVM.
- **Driver** — runs your `main`, creates the SparkContext, builds the DAG, breaks the app into **jobs → stages → tasks**, schedules and monitors tasks, and gathers results. **Single point of failure** — if the driver dies, the application dies. One driver per application.
- **Executor** — a JVM process on a worker node holding CPU + memory. Runs tasks (one task per core per partition), reports status to the driver, and can **cache** intermediate data in memory. Executors live for the lifetime of the application.
- **Cluster Manager** — allocates resources, launches/manages executors, detects node failures and reallocates. Types: **Standalone**, **YARN**, **Mesos**, **Kubernetes**.

**Job → Stage → Task hierarchy**
- **Job** — triggered by one action.
- **Stage** — a set of tasks with no shuffle between them; boundaries are wide transformations.
- **Task** — the smallest unit; runs on one core against one partition.

**Execution modes**

| Mode | Where the driver runs | Use |
|---|---|---|
| **Local** | Single JVM on your machine (driver + executor together) | Dev / testing on a laptop |
| **Client** | On the client/edge machine (outside the cluster) | Interactive / debugging; if the client dies, the app dies — not for production |
| **Cluster** | Inside the cluster (on a worker/edge node) | Production, long-running jobs; survives client logoff |

**Spark memory management (executor):** heap is split into **Execution memory** (shuffles, joins, sorts, aggregations) and **Storage memory** (cache/broadcast). They share a **unified region** (`spark.memory.fraction`) and can borrow from each other; execution can evict cached blocks under pressure. **User memory** holds UDF data structures; **reserved memory** is a fixed safety buffer. Tungsten uses off-heap memory to reduce GC pressure.

---

## Hands-on / Commands / Code

### SparkSession creation

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .appName("ETLProcess")
         .config("spark.sql.shuffle.partitions", "200")
         .config("spark.sql.adaptive.enabled", "true")
         .getOrCreate())
```

### Extraction (read)

```python
df_csv     = spark.read.csv("path/to/csv", inferSchema=True, header=True)
df_json    = spark.read.json("path/to/json")
df_parquet = spark.read.parquet("path/to/parquet")

df_jdbc = (spark.read.format("jdbc")
           .option("url", jdbc_url)
           .option("dbtable", "table_name")
           .option("user", "username")
           .option("password", "password")
           .load())
```

### Defining an explicit schema (StructType)

```python
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

schema = StructType([
    StructField("firstname", StringType(),  True),
    StructField("lastname",  StringType(),  True),
    StructField("id",        StringType(),  True),
    StructField("salary",    IntegerType(), True),
])
df = spark.createDataFrame(data=data, schema=schema)
df.printSchema()
df.show(truncate=False)
```

### Transformations

```python
from pyspark.sql import functions as F

df.select("col1", "col2")
df.filter((F.col("col1") > value) & (F.col("col2") < other))
df.withColumn("new_col", F.col("col") + 10)
df.withColumnRenamed("old", "new")
df.groupBy("dept").agg(F.sum("salary").alias("total"), F.avg("age").alias("avg_age"))
df1.join(df2, df1.id == df2.id, "inner")
df.orderBy(F.col("salary").desc())
df.dropDuplicates(["dept", "salary"])
```

### Handling missing values / data cleaning

```python
df.na.drop()                              # drop rows with any null
df.na.drop(subset=["salary"])             # drop only where salary is null
df.na.fill(0)                             # fill all numeric nulls with 0
df.na.fill({"city": "Unknown", "age": 0})
df.na.replace(["N/A", ""], [None])        # normalize placeholders to null
df.withColumn("name", F.trim(F.lower(F.col("name"))))   # standardize text
df.withColumn("amount", F.col("amount").cast("double")) # fix types
df.dropDuplicates()                       # de-duplicate
```

### Handling corrupted records

```python
# Read modes: PERMISSIVE (default, nulls + _corrupt_record), DROPMALFORMED, FAILFAST
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

schema = StructType([
    StructField("Agent_ID",       IntegerType(), True),
    StructField("Name",           StringType(),  True),
    StructField("Age",            IntegerType(), True),
    StructField("Salary",         IntegerType(), True),
    StructField("Address",        StringType(),  True),
    StructField("Insurance_Type", StringType(),  True),
    StructField("_corrupt_record", StringType(), True),   # captures bad rows
])

df = (spark.read.format("csv")
      .option("header", "true")
      .option("mode", "PERMISSIVE")
      .schema(schema)
      .load("dbfs:/FileStore/tables/AgentRecords.txt"))

good = df.filter(F.col("_corrupt_record").isNull())
bad  = df.filter(F.col("_corrupt_record").isNotNull())

# Alternatively route bad rows to a quarantine path automatically:
df = (spark.read.format("csv").option("header", "true").schema(schema)
      .option("badRecordsPath", "dbfs:/FileStore/tables/bad_records")
      .load(file_path))
```

### Window functions

```python
from pyspark.sql.window import Window
from pyspark.sql import functions as F

w = Window.partitionBy("dept").orderBy(F.col("salary").desc())

df = (df
      .withColumn("rank",       F.rank().over(w))
      .withColumn("dense_rank", F.dense_rank().over(w))
      .withColumn("row_num",    F.row_number().over(w)))

# Running total / moving average
w2 = Window.partitionBy("account").orderBy("date").rowsBetween(Window.unboundedPreceding, 0)
df = df.withColumn("running_total", F.sum("amount").over(w2))
```

### UDFs (use built-ins first — UDFs bypass Catalyst)

```python
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

@udf(returnType=StringType())
def initcap_custom(s):
    return s.title() if s else s

df = df.withColumn("name_clean", initcap_custom(F.col("name")))

# Prefer pandas_udf (vectorized, Arrow) for performance-critical Python logic
from pyspark.sql.functions import pandas_udf
@pandas_udf("double")
def add_tax(s):
    return s * 1.1
```

### Spark SQL

```python
df.createOrReplaceTempView("employees")
spark.sql("""
    SELECT dept, AVG(salary) AS avg_sal
    FROM employees
    WHERE salary > 3000
    GROUP BY dept
""").show()
```

### Performance tuning

```python
from pyspark.sql.functions import broadcast

df.cache()                                   # persist for reuse
df1.join(broadcast(df2), "id")               # force broadcast join
df.repartition(10, "key")                    # increase parallelism / redistribute
df.coalesce(1)                               # reduce partitions before write
df.explain(True)                             # inspect the physical plan
spark.conf.set("spark.sql.shuffle.partitions", 400)
```

### Partitioning & bucketing on write

```python
df.write.partitionBy("date_col").parquet("path/out")            # directory partitioning
df.write.bucketBy(42, "key_col").sortBy("sort_col").saveAsTable("bucketed_table")
```

### Structured Streaming

```python
stream = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "broker:9092")
          .option("subscribe", "events")
          .load())

agg = (stream
       .selectExpr("CAST(value AS STRING) AS json")
       .withWatermark("event_time", "10 minutes")     # bound state for late data
       .groupBy(F.window("event_time", "5 minutes"))
       .count())

query = (agg.writeStream
         .format("console")
         .outputMode("update")
         .option("checkpointLocation", "/chk/events")   # exactly-once recovery
         .trigger(processingTime="30 seconds")
         .start())
query.awaitTermination()
```

### spark-submit (deployment)

```bash
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --num-executors 10 \
  --executor-cores 4 \
  --executor-memory 8g \
  --driver-memory 4g \
  --conf spark.sql.shuffle.partitions=400 \
  etl_job.py
```

---

## Q&A

### Basic

**Q. What is Apache Spark?**
A unified, open-source, in-memory distributed compute engine for large-scale data processing and ML. Provides high-level APIs in Scala, Java, Python, R, plus libraries: Spark SQL, Structured Streaming, MLlib, GraphX.

**Q. Why is Spark faster than Hadoop MapReduce?**
Spark keeps intermediate data **in memory** and pipelines operations, while MapReduce writes intermediate results to disk between every map and reduce. Spark's DAG allows many stages and optimizations, versus MapReduce's rigid two-stage model.

**Q. What is an RDD?**
Resilient Distributed Dataset — an immutable, partitioned, fault-tolerant collection that can be operated on in parallel. Fault tolerance comes from **lineage** (recompute lost partitions), not replication.

**Q. Transformation vs Action?**
Transformations are **lazy** and produce a new RDD/DataFrame (`map`, `filter`, `join`). Actions **trigger execution** and return a value to the driver or write output (`collect`, `count`, `show`, `write`).

**Q. What is lazy evaluation and why does it matter?**
Spark defers computation until an action, so it can build and optimize the entire DAG at once (predicate pushdown, column pruning), avoiding wasted work.

**Q. What is a DataFrame?**
A distributed collection of data organized into named columns — conceptually a table — with schema and Catalyst optimizations. The best default in PySpark.

**Q. SparkContext vs SparkSession?**
`SparkContext` is the low-level connection to the cluster (needed for RDDs); `SparkSession` (Spark 2.0+) is the unified entry point that wraps SparkContext/SQLContext/HiveContext and supports DataFrames. One SparkContext per JVM.

**Q. Driver vs Executor?**
The Driver is the master — it builds the DAG, schedules tasks, and gathers results (single point of failure). Executors are worker JVMs that run tasks against partitions and cache data.

**Q. What is a partition?**
A logical chunk of the dataset that Spark processes as one unit of parallelism; one task processes one partition on one core.

**Q. What is Spark SQL?**
A module for structured data processing that lets you query DataFrames and external sources with SQL, blurring the line between relational tables and distributed datasets, all optimized by Catalyst.

### Intermediate

**Q. Narrow vs wide transformations?**
Narrow (`map`, `filter`) keep a one-to-one partition dependency with no shuffle. Wide (`groupByKey`, `join`, `distinct`) require a shuffle and create stage boundaries. Prefer narrow; minimize shuffles.

**Q. reduceByKey vs groupByKey?**
`reduceByKey` performs **map-side (local) aggregation** before the shuffle, so far less data crosses the network — always prefer it. `groupByKey` shuffles all key-value pairs with no local combine — avoid it for aggregations.

**Q. repartition vs coalesce?**
`repartition(n)` does a **full shuffle** to produce n roughly-equal partitions (up or down). `coalesce(n)` **avoids a full shuffle** by merging existing partitions and can only reduce the count. Use coalesce before writing to cut small files.

**Q. cache vs persist?**
`cache()` is `persist(MEMORY_AND_DISK)` for DataFrames (`MEMORY_ONLY` for RDDs). `persist(level)` lets you choose storage levels (memory/disk, serialized, replicated). Both speed up reuse; `unpersist()` to release.

**Q. DAG vs Lineage graph?**
The **DAG** is the physical plan of stages/tasks used to schedule execution. The **lineage graph** is the logical, bottom-to-top dependency chain used to **recompute lost partitions** for fault tolerance.

**Q. What are broadcast variables and accumulators?**
**Broadcast variables** cache a read-only value on every executor (e.g. a small lookup table) to avoid shipping it with every task. **Accumulators** are write-only-add shared variables (counters/sums) safely updated across tasks; only the driver reads them.

**Q. What is a shuffle and why is it expensive?**
Physical redistribution of data across the network to co-locate records for wide operations. It involves disk I/O, serialization, and network transfer — usually the top bottleneck. Controlled by `spark.sql.shuffle.partitions`.

**Q. Read modes for corrupted records?**
`PERMISSIVE` (default: parse what it can, nulls for the rest, bad row in `_corrupt_record`), `DROPMALFORMED` (silently drop bad rows), `FAILFAST` (throw on the first bad row).

**Q. Write modes in Spark?**
`append` (add files), `overwrite` (delete then write), `errorIfExists` (default, error if path exists), `ignore` (no-op if path exists).

**Q. Managed vs external tables?**
Managed: Spark owns data + metadata; `DROP` deletes both. External: you own the data location; `DROP` deletes only metadata, data survives.

**Q. What are the ways to define a schema?**
InferSchema (Spark samples the data), implicit schema (self-describing formats like Parquet/JSON), or explicit schema — programmatically via `StructType`/`StructField`, or via a DDL string (e.g. `"id INT, name STRING"`).

**Q. Serialization vs deserialization trade-off?**
Serialized (bytes) storage uses less memory but costs CPU to encode/decode; deserialized (objects) uses more memory but is faster to access. `*_SER` storage levels trade CPU for memory.

### Advanced

**Q. Explain Catalyst and Tungsten.**
**Catalyst** is the query optimizer: logical plan → optimized logical plan → physical plans → cost-based selection, applying predicate pushdown, column pruning, constant folding, join reordering. **Tungsten** is the execution engine: off-heap memory management, cache-aware processing, and whole-stage code generation that compiles a stage into one JVM function for CPU efficiency.

**Q. How does Spark choose a join strategy, and how do you optimize a big-small join?**
If one side is under `spark.sql.autoBroadcastJoinThreshold` (10 MB default), Spark uses a **broadcast hash join** (ships the small side to every executor, no shuffle). Otherwise a **sort-merge join** (both sides shuffled + sorted). Force a broadcast with `broadcast(df)` when the optimizer underestimates size.

**Q. How do you detect and fix data skew?**
Symptom: one or a few tasks run far longer / spill while others finish. In the UI, one partition is huge. Fixes: (1) broadcast the small side; (2) enable **AQE skew join** (`spark.sql.adaptive.skewJoin.enabled`); (3) **salting** — append a random suffix `0..N` to the skewed key on the large side, explode the small side across the same suffixes, join on the salted key, then aggregate away the salt.

**Q. What does AQE do?**
Adaptive Query Execution re-optimizes at runtime using actual shuffle statistics: coalesces shuffle partitions, converts sort-merge to broadcast joins when a side is small, and splits skewed partitions. Enabled by default in Spark 3.2+.

**Q. How does fault tolerance work?**
Lineage lets Spark recompute only the lost partitions of an RDD/DataFrame after a node failure. Actions guarantee accumulator updates apply once. For streaming, **checkpointing** + **write-ahead logs** provide exactly-once recovery.

**Q. How do you tune Spark memory / avoid OOM and spills?**
Right-size `executor-memory`/`executor-cores` (avoid fat executors that GC-thrash and thin ones that underutilize); tune `spark.sql.shuffle.partitions` so each shuffle partition is ~100–200 MB; cache selectively and `unpersist`; use serialized storage levels under memory pressure; filter and project early (predicate pushdown / column pruning); prefer built-in functions over Python UDFs.

**Q. Why avoid Python UDFs when possible?**
Python UDFs run row-by-row in a separate Python process, serialize data across the JVM↔Python boundary, and are **opaque to Catalyst** (no pushdown/codegen). Prefer built-in `pyspark.sql.functions`; if you must use Python, use **vectorized `pandas_udf`** (Arrow-based, batch processing).

**Q. What are the storage levels in persist?**
`MEMORY_ONLY`, `MEMORY_ONLY_SER`, `MEMORY_AND_DISK`, `MEMORY_AND_DISK_SER`, `DISK_ONLY`, and replicated variants (`_2`). `MEMORY_ONLY` equals `cache()` for RDDs.

**Q. Explain watermarking in Structured Streaming.**
A watermark (`withWatermark("ts", "10 minutes")`) tells Spark how late data can arrive; state older than the watermark is dropped, bounding memory for windowed aggregations and enabling correct handling of late events.

**Q. What is checkpointing and how does it differ from caching?**
Caching keeps data in memory/disk but **retains lineage** (recomputable). Checkpointing writes data (or streaming state) to reliable storage (HDFS/S3) and **truncates lineage**, protecting against very long lineage chains and enabling streaming recovery. Streaming requires a `checkpointLocation`.

**Q. Partitioning vs bucketing on write?**
`partitionBy` creates directory-per-value layout enabling partition pruning on filters (good for high-selectivity, low-cardinality columns like date). `bucketBy` hashes rows into a fixed number of buckets and can pre-sort, enabling shuffle-free joins/aggregations on the bucket key.

### Scenario-based

**Q. Your job's `collect()` causes a driver OOM. Why and what do you do?**
`collect()` pulls the entire dataset to the driver's memory. For large results, use `take(n)`/`show()` for inspection, or `write` the output to storage instead of collecting. If you truly need to iterate, use `toLocalIterator()`.

**Q. A join between a 2 TB fact table and a 50 MB dimension table is slow with lots of shuffle. Fix it.**
Wrap the small dimension in `broadcast(dim)` (or raise `autoBroadcastJoinThreshold`) so Spark uses a broadcast hash join and skips shuffling the 2 TB fact table.

**Q. Your Parquet output has thousands of tiny files. How do you fix it?**
`coalesce(n)` (or `repartition(n)`) before `write` to consolidate partitions; choose n so each output file is ~128 MB–1 GB. Consider `partitionBy` only on low-cardinality columns to avoid explosion.

**Q. A daily incremental load must not reprocess history. How do you design it?**
Track a high-water mark (max timestamp / offset) from the last run; filter source on `event_time > last_watermark` (predicate pushdown), transform, and append. Persist the new watermark. In streaming, checkpointing + Kafka offsets give this for free.

---

## Real-World Scenarios

### 1) Real-time fraud pipeline: Kafka → Spark Structured Streaming → Delta, orchestrated by Airflow

**Problem:** Card transactions land in Kafka; you must flag suspicious transactions within seconds, enrich them against a customer-risk dimension, and land results for analysts, while tolerating late events and node failures.

**Solution:**
- Spark `readStream` from Kafka with `startingOffsets` managed via `checkpointLocation` (exactly-once).
- Parse JSON, `withWatermark("event_time", "10 minutes")` to bound state; window aggregations detect velocity spikes (many transactions per card in 5 min).
- `broadcast()` the small customer-risk dimension for a shuffle-free enrichment join.
- Apply cleaning (null handling, type casts) and rule/model scoring; write flagged events to a **Delta** table with `outputMode("append")`.
- Airflow orchestrates the batch backfill DAG and monitors the streaming job's health / restarts; a downstream Airflow task compacts small Delta files nightly (`OPTIMIZE`).

**Stack:** Kafka, Spark (Structured Streaming), Delta Lake, Airflow

### 2) Sqoop → HDFS → Spark → Hive warehouse (batch ETL)

**Problem:** Nightly, pull incremental sales from an OLTP MySQL DB, clean and conform it, and publish partitioned tables for BI on Hive.

**Solution:**
- **Sqoop** (or Spark JDBC read) extracts only rows newer than the last watermark into HDFS as Parquet.
- Spark reads Parquet, applies data cleaning (`na.fill`, `dropDuplicates`, trims, type casts), routes corrupted records to a quarantine path via `badRecordsPath`.
- Conform dimensions with broadcast joins; compute aggregates; `write.partitionBy("sale_date").saveAsTable("sales_fact")` into the Hive metastore.
- Airflow schedules the DAG (Sqoop task → Spark task → data-quality check task → Hive `MSCK REPAIR`/refresh).

**Stack:** Sqoop, HDFS, Spark, Hive, Airflow

### 3) Fixing a skewed join in a marketing attribution job

**Problem:** Joining clicks to a `campaign_id` dimension, but one mega-campaign holds 60% of all clicks → one Spark task runs for hours while others finish in minutes.

**Solution:**
- Confirm skew in the Spark UI (one giant task, heavy spill).
- Enable AQE skew handling (`spark.sql.adaptive.enabled`, `spark.sql.adaptive.skewJoin.enabled`).
- If still skewed, **salt**: add `salt = floor(rand()*16)` to the large side's key; cross-join the small side against `explode(0..15)` so every salted key has a match; join on `(campaign_id, salt)`; then drop `salt`. Load is now spread across 16 partitions.

**Stack:** Spark (AQE + salting)

### 4) Building a curated data lake (Bronze → Silver → Gold) on S3

**Problem:** Raw semi-structured JSON/CSV lands in S3; downstream teams need clean, deduplicated, query-optimized tables.

**Solution:**
- **Bronze:** ingest raw files as-is with `PERMISSIVE` mode + `_corrupt_record` captured; append to Delta/Parquet.
- **Silver:** clean — enforce schema (`StructType`), `na.fill`/`na.drop`, `dropDuplicates` on business keys, standardize casing and dates, quarantine bad rows; `partitionBy` a date column.
- **Gold:** business-level aggregates and conformed dimensions via broadcast joins; `coalesce` to right-size files; expose as Hive/Glue tables for BI.
- Tune `spark.sql.shuffle.partitions`, enable AQE, cache reused Silver datasets.

**Stack:** Spark, Delta/Parquet, S3, AWS Glue Catalog, Airflow

---

## Cheat Sheet

- **Speed source:** in-memory + DAG + Catalyst/Tungsten; MapReduce hits disk between stages.
- **RDD** = low-level, immutable, lineage-based fault tolerance. **DataFrame** = schema + Catalyst (use in PySpark). **Dataset** = typed, Scala/Java only.
- **Transformations are lazy; actions trigger execution.** Narrow = no shuffle; wide = shuffle = stage boundary.
- **Prefer `reduceByKey` over `groupByKey`** (map-side combine). **`repartition`** = full shuffle; **`coalesce`** = minimal shuffle, decrease only.
- **`cache()`** = `persist(MEMORY_AND_DISK)` for DataFrames; pick levels with `persist()`; always `unpersist()`.
- **Joins:** broadcast small side (< 10 MB default) → no shuffle; else sort-merge. Force with `broadcast(df)`.
- **Skew fixes:** broadcast, AQE skew join, or salting.
- **Enable AQE** (`spark.sql.adaptive.enabled=true`): coalesces partitions, converts to broadcast, splits skew at runtime.
- **Tune `spark.sql.shuffle.partitions`** (default 200) so each shuffle partition ≈ 100–200 MB.
- **Corrupted records:** `mode` = PERMISSIVE / DROPMALFORMED / FAILFAST; capture with `_corrupt_record` or `badRecordsPath`.
- **Cleaning:** `na.drop`, `na.fill`, `na.replace`, `dropDuplicates`, `trim/lower`, `cast`.
- **Prefer built-in functions over Python UDFs**; if needed, use vectorized `pandas_udf`.
- **Driver = single point of failure.** Cluster mode for production; client mode for debugging; local for dev.
- **Streaming:** `readStream` → `withWatermark` → aggregate → `writeStream` with `checkpointLocation` (exactly-once) + output mode (append/update/complete).
- **Debug plans with `df.explain(True)`;** monitor jobs/stages/tasks in the Spark UI (`:4040`).
- **Write layout:** `partitionBy` (low-cardinality filters), `bucketBy` (shuffle-free joins), `coalesce` before write to avoid tiny files.
