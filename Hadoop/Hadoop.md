# Apache Hadoop (HDFS + YARN) — Complete Study Guide

## Overview

**Apache Hadoop** is an open-source framework for **distributed storage and distributed processing** of massive datasets across clusters of commodity hardware. It scales *out* (add cheap nodes) rather than *up* (buy a bigger server), and it is designed so that hardware failure is expected and handled automatically, not treated as an exception.

Hadoop has three pillars:

| Layer | Component | Role |
|-------|-----------|------|
| Storage | **HDFS** (Hadoop Distributed File System) | Store huge files as replicated blocks across many nodes |
| Resource management | **YARN** (Yet Another Resource Negotiator) | Allocate CPU/memory to jobs; schedule containers |
| Processing | **MapReduce** (and Spark, Tez, Flink on YARN) | Parallel batch computation, moving compute to the data |
| Glue | **Hadoop Common** | Shared libraries, I/O, security, RPC utilities |

**Where it fits in a data pipeline:** Hadoop is the classic on-prem **data lake** foundation. Raw structured/semi-structured/unstructured data lands in HDFS (via Sqoop from RDBMS, Flume/Kafka from streams, or `distcp`). It is then processed by Hive, Spark, or MapReduce and served downstream to BI tools, ML pipelines, or HBase for random access.

**When to use Hadoop / HDFS:**
- Very large files (GBs–PBs), write-once-read-many, batch analytics.
- Cheap, fault-tolerant, horizontally scalable storage.
- Schema-on-read flexibility across diverse formats.

**When NOT to use it:**
- **Low-latency / real-time** lookups (use HBase, Cassandra, or a real DB).
- **Lots of small files** — each file/block/dir is ~150 bytes in NameNode RAM, so millions of tiny files exhaust NameNode memory (the "small-files problem").
- **Transactional / OLTP** workloads needing ACID and random updates (use an RDBMS).
- **Iterative in-memory** algorithms (Spark is far better than MapReduce here).

### Hadoop vs RDBMS

| Aspect | RDBMS | Hadoop |
|--------|-------|--------|
| Data | Structured, fixed schema | Structured + semi + unstructured |
| Schema | Schema-on-write | Schema-on-read |
| Scaling | Vertical (bigger box) | Horizontal (more nodes) |
| Throughput vs latency | Low-latency queries | High-throughput batch |
| Writes | Read/write, many updates | Write-once, read-many |
| Integrity | ACID | Eventual/replica-based durability |
| Cost | Expensive hardware/licenses | Commodity hardware, open source |

---

## Core Concepts

### The 5 V's of Big Data
- **Volume** — sheer scale (TB → PB → EB).
- **Velocity** — speed of generation/ingest (real-time streams, logs, IoT).
- **Variety** — structured, semi-structured (JSON/XML/logs), unstructured (text, images, video).
- **Veracity** — trustworthiness/accuracy; data can be noisy, incomplete, inconsistent.
- **Value** — the ultimate goal: turning data into actionable insight.

### HDFS fundamentals
- **Block**: the smallest unit HDFS reads/writes. Default **64 MB in Hadoop 1**, **128 MB in Hadoop 2**, tunable (often 256 MB in Hadoop 3). Large blocks minimize seek overhead and reduce NameNode metadata.
- **Replication factor**: default **3**. Each block is stored on multiple DataNodes so a node loss doesn't lose data.
- **Write-once, read-many**: files are immutable after write (append supported); this simplifies coherency.
- **Rack awareness**: the NameNode places replicas across racks — typically one replica on the local rack, two on a remote rack — balancing fault tolerance (survive a rack failure) against network cost (rack-local reads are cheaper).

### InputSplit vs Block
- **Block** = *physical* division of data on disk (a record can straddle two blocks).
- **InputSplit** = *logical* division fed to one map task; it respects record boundaries. `RecordReader` turns a split into (key, value) pairs for the mapper.

### MapReduce model
- **Map**: processes an input split in parallel, emits intermediate `(key, value)` pairs.
- **Shuffle & Sort**: intermediate pairs are partitioned (default *Hash* partitioner), sorted by key, and moved so all values for a key land on one reducer. This is the network-heavy phase; combiners and compression reduce traffic.
- **Combiner**: an optional "mini-reducer" run on the map side to pre-aggregate and cut shuffle volume.
- **Reduce**: receives `(key, [values])`, aggregates, writes final output to HDFS.

Reducer core methods: `setup()`, `reduce()` (once per key), `cleanup()`.

### File formats & compression

| Format | Type | Notes |
|--------|------|-------|
| **Text/CSV** | Row, plain | Human-readable, not splittable if gzipped |
| **SequenceFile** | Row, binary K/V | Splittable even when compressed (block/record level) |
| **Avro** | Row, binary | Schema embedded, great for evolving schemas & ingest |
| **Parquet** | **Columnar** | Best for analytics — column pruning + predicate pushdown |
| **ORC** | **Columnar** | Hive-optimized, strong compression, lightweight indexes |

**Compression codecs:** `gzip` (high ratio, **not splittable**), `bzip2` (splittable, slow), **`Snappy`** and **`LZO`** (fast, splittable-ish, low CPU — preferred for hot data). Rule of thumb: use *splittable* compression (or columnar formats) so blocks can be processed in parallel.

### The small-files problem
Every file, directory, and block is an object of ~150 bytes in NameNode heap. Millions of small files bloat NameNode memory and spawn one map task per tiny file (inefficient). **Fixes:** `HAR` (Hadoop Archives), `SequenceFile`/Avro containers, CombineFileInputFormat, or compaction jobs that merge small files.

### Hadoop ecosystem (quick map)

| Tool | Purpose |
|------|---------|
| **Hive** | SQL-on-Hadoop data warehouse (HiveQL → MR/Tez/Spark) |
| **Pig** | Procedural data-flow scripting (Pig Latin) |
| **HBase** | NoSQL, low-latency random read/write on HDFS (BigTable-like) |
| **Spark** | Fast in-memory processing engine (≈100× MR for iterative work) |
| **Sqoop** | Bulk import/export between RDBMS ⇄ HDFS |
| **Flume** | Streaming log/event ingestion into HDFS |
| **Kafka** | Distributed pub/sub messaging backbone |
| **Oozie / Airflow** | Workflow scheduling & dependency orchestration |
| **ZooKeeper** | Distributed coordination, leader election, HA failover |
| **Mahout** | Machine-learning library on Hadoop |

---

## Architecture

### HDFS + YARN cluster (Hadoop 2/3)

```
                         ┌──────────────────────────────────────┐
                         │            MASTER NODE(S)             │
                         │                                        │
        Client ───────►  │  NameNode (fsimage + edits, metadata) │
                         │  ResourceManager (YARN scheduler)     │
                         │  [Standby NameNode]  [ZKFC]           │
                         └───────────────┬───────────────────────┘
                                         │ heartbeats + block reports
        ┌────────────────────────────────┼────────────────────────────────┐
        ▼                                 ▼                                 ▼
┌────────────────┐              ┌────────────────┐               ┌────────────────┐
│  WORKER NODE 1 │              │  WORKER NODE 2 │               │  WORKER NODE N │
│  DataNode      │              │  DataNode      │               │  DataNode      │
│  NodeManager   │              │  NodeManager   │               │  NodeManager   │
│  ┌──────────┐  │              │  ┌──────────┐  │               │  ┌──────────┐  │
│  │ Blk A(r1)│  │              │  │ Blk A(r2)│  │               │  │ Blk A(r3)│  │
│  │Container │  │              │  │AppMaster │  │               │  │Container │  │
│  └──────────┘  │              │  └──────────┘  │               │  └──────────┘  │
└────────────────┘              └────────────────┘               └────────────────┘
     RACK 1                          RACK 1                            RACK 2
```

### HDFS daemons
- **NameNode (master)** — the heart of HDFS. Holds all filesystem **metadata in RAM** (directory tree, file→block map, block→DataNode locations, permissions). Persists namespace to **`fsimage`** and logs changes to **`edits`**. If it dies, HDFS is inaccessible — it is the single point of failure (mitigated by HA). *Not commodity hardware* — must be reliable, high-memory.
- **DataNode (slaves)** — store and serve actual block data; handle client read/write; send periodic **heartbeats** (liveness) and **block reports** (inventory) to the NameNode.
- **Secondary NameNode** — **NOT a backup / not a hot standby.** It periodically pulls `fsimage` + `edits` from the NameNode, **merges them into a fresh checkpoint** (`fsimage`), and ships it back, keeping the edit log from growing unbounded. Deploy it on a separate machine with NameNode-sized memory.

### YARN daemons
- **ResourceManager (RM, master)** — global authority for cluster resources. Its **Scheduler** allocates containers (CPU/mem) per policy (Capacity, Fair, FIFO); the **ApplicationsManager** accepts job submissions and launches each job's ApplicationMaster.
- **NodeManager (NM, per worker)** — manages resources on one node, launches/monitors **containers**, reports usage to the RM.
- **ApplicationMaster (AM, one per job)** — negotiates resources with the RM, works with NMs to run and monitor the job's tasks, handles task-level fault tolerance. This per-application design is what lets Spark, Tez, Flink, etc. all run on YARN.
- **Container** — a bundle of resources (memory + vCores) on a node where a task actually runs.

### Read path (HDFS)
1. Client asks NameNode for block locations of the file.
2. NameNode returns, per block, a **sorted list of DataNodes** (nearest first, by rack).
3. Client streams each block directly from the closest DataNode; on failure it falls back to the next replica and verifies checksums.

### Write path (HDFS)
1. Client asks NameNode to create the file; NameNode checks permissions and returns target DataNodes for the first block.
2. Data is written as a **replication pipeline**: client → DN1 → DN2 → DN3 (packets forwarded down the chain).
3. Each DataNode ACKs back up the pipeline; once all replicas are written, the block is committed and the NameNode records locations.

### High Availability (HA)
Removes the NameNode single-point-of-failure using **two NameNodes** (Active + Standby) sharing edits via a **quorum of JournalNodes**. **ZooKeeper + ZKFC (failover controller)** detect the Active's death and promote the Standby automatically. DataNodes send block reports to both.

### Federation
Multiple **independent NameNodes**, each managing a slice of the namespace (its own *namespace volume*), all sharing the same pool of DataNodes. This scales namespace/metadata horizontally beyond one NameNode's RAM and isolates tenants.

---

## Hands-on / Commands / Code

### Starting & stopping daemons
```bash
start-all.sh          # start HDFS + YARN daemons (deprecated but common)
stop-all.sh           # stop everything
start-dfs.sh          # start only HDFS (NameNode, DataNodes, SecondaryNN)
stop-dfs.sh
start-yarn.sh         # start only YARN (ResourceManager, NodeManagers)
stop-yarn.sh
jps                   # Java Process Status — verify which daemons are running
hadoop-daemon.sh start namenode   # start an individual HDFS daemon
yarn-daemon.sh   start resourcemanager  # start an individual YARN daemon
```

### HDFS filesystem commands (`hdfs dfs -...`, older `hadoop fs -...`)
```bash
hdfs dfs -ls /                         # list directory
hdfs dfs -ls -R /data                  # recursive list
hdfs dfs -mkdir /user/abhi             # make directory
hdfs dfs -mkdir -p /dir1/dir2          # make nested dirs
hdfs dfs -touchz /user/abhi/file.txt   # create empty file
hdfs dfs -put  local.csv /user/abhi/   # copy LOCAL -> HDFS  (= -copyFromLocal)
hdfs dfs -get  /user/abhi/file.txt .   # copy HDFS  -> LOCAL (= -copyToLocal)
hdfs dfs -cp   /a/f /b/                 # copy within HDFS
hdfs dfs -mv   /a/f /b/                 # move/rename within HDFS
hdfs dfs -cat  /user/abhi/file.txt      # print file to stdout
hdfs dfs -tail /user/abhi/file.txt      # last KB of a file
hdfs dfs -rm       /user/abhi/file.txt  # delete file
hdfs dfs -rm -r    /user/abhi/olddir    # delete directory recursively
hdfs dfs -du -h    /user/abhi           # disk usage (human-readable)
hdfs dfs -count    /user/abhi           # #dirs, #files, size
hdfs dfs -chmod 755 /user/abhi          # change permissions
hdfs dfs -chown abhi:hdfs /user/abhi    # change owner
```

### Replication, health & admin
```bash
hdfs dfs -setrep -w 2 -R /user/abhi          # change replication factor to 2
hdfs fsck / -files -blocks -locations        # filesystem check: health, blocks, locations
hdfs dfsadmin -report                        # cluster capacity & DataNode status
hdfs dfsadmin -safemode get|enter|leave      # NameNode read-only safe mode
hdfs balancer -threshold 10                  # rebalance blocks across DataNodes
hadoop distcp hdfs://nnA/data hdfs://nnB/data # parallel inter-cluster copy
```

### YARN job/app commands
```bash
yarn application -list                    # list running/finished apps
yarn application -status <appId>          # app details
yarn application -kill  <appId>           # kill an application
yarn node -list                           # list NodeManagers
yarn logs -applicationId <appId>          # fetch aggregated container logs
```

### Config files (in `$HADOOP_HOME/etc/hadoop/`)
```bash
core-site.xml     # fs.defaultFS, common settings (e.g. hdfs://namenode:8020)
hdfs-site.xml     # dfs.replication, block size, NameNode/DataNode dirs
yarn-site.xml     # ResourceManager address, scheduler, memory
mapred-site.xml   # MapReduce framework (mapreduce.framework.name=yarn)
```

### Essential Linux commands (data-engineer daily driver)
```bash
pwd                       # print working directory
ls -la                    # list files (long, hidden)
cd /path                  # change directory
mkdir -p a/b/c            # create nested dirs
cp -r src dst             # copy recursively
mv old new                # move/rename
rm -rf dir                # force remove dir
cat / less / head / tail  # view files (tail -f follows logs)
grep -i "error" app.log   # search text (case-insensitive)
find / -name "*.log"      # find files
chmod 755 file            # permissions;  chown user:grp file
ps -ef | grep java        # find processes;  kill -9 <pid>
df -h  /  du -sh dir       # disk free / dir size
tar -xzvf file.tar.gz     # extract;  gzip/gunzip for compression
scp file user@host:/path  # secure copy;  ssh user@host to log in
export VAR=value          # set env var (e.g. HADOOP_HOME, JAVA_HOME)
```

### WordCount mapper (Python, Hadoop Streaming)
```python
#!/usr/bin/env python3
import sys
for line in sys.stdin:
    for word in line.strip().split():
        print(f"{word}\t1")        # emit (word, 1)
```
```python
#!/usr/bin/env python3
# reducer.py — input arrives sorted by key
import sys
current, count = None, 0
for line in sys.stdin:
    word, c = line.strip().split("\t")
    if word == current:
        count += int(c)
    else:
        if current: print(f"{current}\t{count}")
        current, count = word, int(c)
if current: print(f"{current}\t{count}")
```
```bash
# Run via Hadoop Streaming
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \
  -input  /data/input   -output /data/output \
  -mapper mapper.py     -reducer reducer.py \
  -file   mapper.py     -file   reducer.py
```

---

## Q&A

### Basic

**Q: What is Apache Hadoop?**
A: An open-source framework for distributed **storage (HDFS)** and distributed **processing (MapReduce on YARN)** of large datasets across clusters of commodity hardware. It is horizontally scalable and fault-tolerant, continuing to operate through node failures.

**Q: What are the core components of Hadoop?**
A: **HDFS** (storage), **YARN** (resource management), **MapReduce** (batch processing), and **Hadoop Common** (shared libraries/utilities).

**Q: What are the three cluster run modes?**
A: **Standalone/Local** (single JVM, no daemons, for debugging), **Pseudo-distributed** (all daemons on one node), and **Fully-distributed** (daemons spread across a real multi-node cluster).

**Q: What is HDFS and what are its daemons?**
A: The Hadoop Distributed File System — master/slave storage. Daemons: **NameNode** (metadata master), **DataNode** (block storage slaves), **Secondary NameNode** (checkpointing helper).

**Q: What is a block? What is the default size and replication factor?**
A: The minimum unit HDFS reads/writes. Default **128 MB** in Hadoop 2 (64 MB in Hadoop 1); default replication factor **3**.

**Q: Why are HDFS blocks so large?**
A: Large blocks minimize disk seek time relative to transfer time and dramatically reduce the amount of metadata the NameNode must track per file.

**Q: What is a heartbeat in HDFS?**
A: A periodic signal from a DataNode to the NameNode (and historically TaskTracker→JobTracker) proving the node is alive. Missed heartbeats within the timeout mark the node dead and trigger re-replication.

**Q: What does the `jps` command do?**
A: **Java Process Status** — lists running JVMs, letting you confirm which Hadoop daemons (NameNode, DataNode, SecondaryNameNode, ResourceManager, NodeManager) are up.

**Q: Is the NameNode commodity hardware?**
A: No. The whole cluster depends on it and it holds all metadata in RAM, so it must be a reliable, high-memory, high-availability machine.

### Intermediate

**Q: NameNode vs Secondary NameNode — is the secondary a backup?**
A: No. The **NameNode** serves live metadata from RAM (`fsimage` + `edits`). The **Secondary NameNode** periodically merges `edits` into `fsimage` to produce a compact checkpoint, preventing edit-log bloat. It is a *checkpointing helper*, not a hot standby. (True failover is the Standby NameNode in HA.)

**Q: What are `fsimage` and `edits`?**
A: `fsimage` is a point-in-time snapshot of the filesystem namespace; `edits` is the append-only journal of changes since the last checkpoint. On startup the NameNode loads `fsimage` and replays `edits`.

**Q: What is rack awareness?**
A: The NameNode's policy for placing block replicas across racks — typically one on the writer's local rack and two on a different rack — so the cluster survives a full rack failure while keeping most reads rack-local (cheaper network).

**Q: InputSplit vs Block?**
A: A **block** is the *physical* on-disk chunk (a record can span two blocks). An **InputSplit** is the *logical* unit handed to one mapper, respecting record boundaries. A `RecordReader` converts a split into key/value pairs.

**Q: What is the shuffle phase and why does it matter?**
A: The phase between map and reduce that **partitions, sorts, and transfers** intermediate pairs so all values for a key reach the same reducer. It's the network-heavy step; combiners and compression reduce its cost.

**Q: What is a Combiner?**
A: A map-side "mini-reducer" that pre-aggregates a mapper's output (e.g., partial sums) before shuffle, cutting network traffic. It must be associative/commutative to be safe.

**Q: What is speculative execution?**
A: If a task runs unusually slowly (a "straggler"), the framework launches a duplicate on another node; whichever finishes first wins and the other is killed — protecting job latency from slow hardware.

**Q: A job spawns 100 tasks and one fails — what happens?**
A: The framework reschedules that task on another node. Only if it fails more than the configured max attempts (default 4) is the whole job killed.

**Q: How many input splits for files of 64 KB, 65 MB, and 127 MB with a 64 MB block?**
A: **5 splits** — 1 (64 KB) + 2 (65 MB) + 2 (127 MB). Each block boundary yields a split.

**Q: How do you override the replication factor?**
A: `hdfs dfs -setrep -w 3 -R /path`, or per-file at copy time: `hdfs dfs -D dfs.replication=2 -put file /path`.

**Q: What are the main Hadoop config files?**
A: `core-site.xml`, `hdfs-site.xml`, `mapred-site.xml`, `yarn-site.xml` (under `etc/hadoop/`).

### Advanced

**Q: Walk through the HDFS write path.**
A: Client → NameNode `create()` (permission check, returns target DataNodes). Client writes to a **replication pipeline** DN1→DN2→DN3, forwarding packets down the chain. ACKs flow back up; once all replicas persist a block, it's committed and the NameNode records its locations. Repeat per block.

**Q: Walk through the HDFS read path.**
A: Client asks NameNode for block locations; NameNode returns DataNodes **sorted by proximity** (rack-aware). Client streams each block from the nearest live replica, verifying checksums and failing over to the next replica if needed.

**Q: How does HDFS High Availability work?**
A: Active + Standby NameNodes share edits through a **quorum of JournalNodes**; DataNodes report to both. **ZooKeeper + ZKFC** monitor health and auto-promote the Standby on failure — eliminating the NameNode single point of failure.

**Q: What is HDFS Federation?**
A: Multiple independent NameNodes each own a portion of the namespace (a *namespace volume*) but share one pool of DataNodes. It scales metadata horizontally past a single NameNode's memory and isolates tenants.

**Q: What happens when a DataNode fails?**
A: The NameNode stops receiving its heartbeats and marks it dead. Since every block is replicated, reads/writes continue from surviving replicas. The NameNode detects under-replicated blocks and instructs other DataNodes to create new replicas back to the target factor; a rebalance may follow.

**Q: What is the small-files problem and how do you fix it?**
A: Each file/dir/block is ~150 bytes in NameNode RAM, so millions of tiny files exhaust NameNode heap and create one wasteful map task each. Fixes: **HAR archives**, **SequenceFiles/Avro** containers, **CombineFileInputFormat**, or periodic **compaction** into larger files.

**Q: Is YARN a replacement for MapReduce?**
A: No. YARN is the generic resource-management/scheduling layer ("Hadoop 2.0" / "MR2"). MapReduce becomes just one application running on YARN; Spark, Tez, and Flink run on it too. YARN is backward-compatible with existing MR jobs.

**Q: What does the ApplicationMaster do?**
A: One per job. It requests containers from the ResourceManager, launches/monitors the job's tasks via NodeManagers, and handles task-level fault tolerance — decoupling per-job scheduling from the cluster-wide RM.

**Q: What is DistCp?**
A: **Distributed Copy** — a MapReduce-based tool for large-scale parallel copies between (or within) HDFS clusters, splitting the workload across many map tasks. Ideal for cluster migration/backup.

**Q: Which compression codecs are splittable, and why care?**
A: `bzip2` is splittable; `gzip` is **not** (a gzipped file forces a single mapper). `Snappy`/`LZO` are fast and preferred for hot data. Splittability lets multiple mappers process one file in parallel — critical for throughput. Columnar formats (Parquet/ORC) sidestep this and add column pruning.

### Scenario-based

**Q: Your NameNode heap is exhausted and jobs launch thousands of tiny map tasks. Diagnose and fix.**
A: Classic small-files problem. Confirm with `hdfs fsck / -files -blocks` and `hdfs dfsadmin -report` (huge block/file count vs modest data). Fix by compacting: run a Spark/Hive job to coalesce small files into large Parquet/ORC files, or archive cold data with `hadoop archive`. Set upstream ingestion (Sqoop/Flume/Spark) to write fewer, larger output files, and enable Hive small-file merge.

**Q: A nightly Sqoop import into Hive is getting slower each week and occasionally the cluster enters safe mode at startup. What's wrong?**
A: The **Secondary NameNode is likely not running**, so `edits` grows unbounded; startup takes long merging it (safe mode). Restore checkpointing (deploy SecondaryNN on a separate machine sized like the NameNode). Separately, Sqoop appends may be creating many small files — switch to incremental `--incremental lastmodified` and compact into partitioned ORC.

**Q: One reducer runs for hours while the rest finish in minutes. Why, and how do you fix it?**
A: **Data skew** — one key has disproportionate values, so its reducer is overloaded (or a straggler node). Confirm via the job's reducer input-record counters. Fixes: add a **Combiner**, use a **custom partitioner** or **salting** to spread the hot key, increase reducer count, or enable **speculative execution** if it's a slow-node straggler rather than skew.

**Q: You must copy 50 TB from an old Hadoop cluster to a new one with minimal downtime. Approach?**
A: Use **`hadoop distcp`** for parallel, restartable inter-cluster transfer (`hadoop distcp hdfs://oldNN/data hdfs://newNN/data`). Run in waves, use `-update`/`-diff` for incremental syncs to catch changes, verify with checksums, and cut over once the delta is tiny. Throttle bandwidth to protect production jobs.

---

## Real-World Scenarios

### 1) Ingest → Store → Warehouse (Sqoop → HDFS → Hive)
**Problem:** Land daily sales from a MySQL OLTP database into the data lake for BI, without hammering the source or drowning the NameNode in small files.
**Solution:** Nightly **Sqoop** incremental import (`--incremental lastmodified --check-column updated_at`) writing to a staging HDFS path as **Avro/Parquet**. A **Hive** external table over partitioned ORC (`partitioned by (dt)`) exposes it to analysts. A compaction step merges the day's files into a few large ORC files, keeping block count low. Orchestrated by **Oozie/Airflow** with a dependency on the source-extract task.
**Stack:** Sqoop, HDFS, Hive, Oozie/Airflow

### 2) Streaming clickstream lake (Kafka → Spark → HDFS + HBase)
**Problem:** Capture high-velocity web clickstream for both batch analytics and real-time user-profile lookups.
**Solution:** **Kafka** buffers events; **Spark Structured Streaming** (on **YARN**) reads topics, writes append-only **Parquet** to HDFS for batch/ML, and upserts aggregated per-user counters into **HBase** for millisecond lookups. HDFS gives cheap durable history; HBase gives random low-latency access — each used for what it's good at.
**Stack:** Kafka, Spark, YARN, HDFS, HBase

### 3) ETL migration off MapReduce (Hive-on-Tez / Spark)
**Problem:** Legacy MapReduce ETL jobs take 6+ hours and miss the morning SLA.
**Solution:** Keep HDFS storage; move compute onto **YARN** with **Hive-on-Tez** or **Spark SQL** (in-memory, DAG execution ≈ orders of magnitude faster than chained MR jobs). Convert row/CSV inputs to **columnar ORC/Parquet** with Snappy so scans prune columns and read less data. Tune YARN container memory and use the Capacity Scheduler to guarantee the ETL queue its resources.
**Stack:** Hive, Tez/Spark, YARN, HDFS

### 4) Cross-cluster DR & rebalancing
**Problem:** A DataNode-heavy cluster is unbalanced after adding new nodes, and there's no disaster-recovery copy.
**Solution:** Run `hdfs balancer -threshold 5` to even block distribution across DataNodes. For DR, schedule `hadoop distcp` snapshots of critical directories to a secondary cluster, using HDFS **snapshots** for consistent point-in-time copies and `-diff` for incremental sync.
**Stack:** HDFS, DistCp, Balancer

---

## Cheat Sheet

**Daemons — where they run**
- Master: **NameNode**, **ResourceManager**, (Secondary/Standby NameNode)
- Worker: **DataNode**, **NodeManager**, containers/ApplicationMaster
- `jps` to verify; `NameNode` down ⇒ HDFS unavailable.

**Key numbers**
- Block: **64 MB** (H1) / **128 MB** (H2) / often 256 MB (H3)
- Replication factor: **3**
- NameNode metadata per object: **~150 bytes**
- Task retry before job kill: **4** attempts

**HDFS commands**
```bash
hdfs dfs -ls / | -mkdir -p /a/b | -put local hdfs | -get hdfs local
hdfs dfs -cat f | -tail f | -rm -r /d | -du -h /d | -count /d
hdfs dfs -setrep -w 2 -R /path        # replication
hdfs fsck / -files -blocks -locations # health
hdfs dfsadmin -report | -safemode leave
hadoop distcp src dst                 # bulk copy
```

**YARN commands**
```bash
yarn application -list | -status <id> | -kill <id>
yarn logs -applicationId <id>
```

**Config files:** `core-site.xml`, `hdfs-site.xml`, `mapred-site.xml`, `yarn-site.xml`

**MapReduce flow:** Input → **Split** → **Map** → **Shuffle & Sort** (partition→sort→transfer) → **Reduce** → Output.

**Formats:** Parquet/ORC (columnar analytics) · Avro (evolving schema/ingest) · SequenceFile (splittable binary K/V) · Snappy (fast codec) · avoid gzip on big splittable files.

**Hadoop 1 vs 2 vs 3**
| | Hadoop 1 | Hadoop 2 | Hadoop 3 |
|--|--|--|--|
| Resource mgmt | JobTracker/TaskTracker | **YARN** (RM/NM/AM) | YARN + improvements |
| Processing | MapReduce only | Any engine on YARN | Same, more engines |
| NameNode | Single point of failure | **HA + Federation** | Multiple standby NNs |
| Block default | 64 MB | 128 MB | 128/256 MB |
| Redundancy | 3× replication | 3× replication | **Erasure Coding** (~50% storage saved) |
| Java | Java 6/7 | Java 7/8 | Java 8+ |

**Golden rules:** move compute to data (data locality) · write-once-read-many · commodity scale-out · design *for* failure · avoid small files · prefer splittable/columnar formats.
