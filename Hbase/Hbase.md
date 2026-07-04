# Apache HBase — Complete Study Guide

## Overview

**Apache HBase** is an open-source, distributed, **column-oriented (wide-column) NoSQL** database modeled after **Google's Bigtable**, written in Java, and part of the Apache Hadoop project. It runs **on top of HDFS** and gives Hadoop random, real-time **read/write** access to Big Data — something plain HDFS/MapReduce cannot do.

Where it fits in a data pipeline:
- HDFS/Hive give you **batch** analytics over huge immutable files.
- HBase sits on the same HDFS but adds **low-latency random access** — millisecond `get`/`put` on a single row key out of billions.
- Typical role: the **serving / operational store** at the end of a pipeline (Spark/MapReduce compute → bulk-load into HBase → apps query by key), or a place to ingest high-velocity writes (sensor/event/time-series data).

**When to use HBase**
- You have **hundreds of millions to billions of rows** (if you only have thousands/millions, an RDBMS is usually better — your data may sit on one node while the cluster idles).
- You need **random, real-time read/write** by row key at scale.
- Your access pattern is **key-based lookups and range scans**, not ad-hoc joins.
- You can live **without** RDBMS features: typed columns, secondary indexes, multi-row transactions, joins, foreign keys, rich SQL.
- You have **enough hardware** (HDFS itself wants ≥5 DataNodes + a NameNode because of default 3× replication). Standalone-on-a-laptop mode is dev only.

**When NOT to use HBase**
- Small datasets, heavy multi-row transactions, complex joins/aggregations as the primary workload, or when you need strong secondary indexing out of the box (use Phoenix for that).
- Cells consistently **> 10 MB** — store the blob in HDFS and keep a pointer in HBase instead.

## Core Concepts

### Data Model
HBase is a **sparse, distributed, persistent, multi-dimensional sorted map**. A cell is addressed by the coordinates:

```
(Row Key, Column Family, Column Qualifier, Timestamp/Version) -> Value (byte[])
```

| Concept | Meaning |
|---|---|
| **Namespace** | Logical grouping of tables (like a database/schema). Default is `default`; system tables live in `hbase`. |
| **Table** | Collection of rows, sorted **lexicographically by row key**. |
| **Row Key** | Unique identifier for a row — the *primary key*. Every interaction starts with the row key. Determines physical sort order & co-location. There are no secondary keys/foreign keys. |
| **Column Family (CF)** | A group of columns physically stored together (one directory / set of HFiles per CF). Must be declared at table-create time. At least one CF is mandatory. Keep the count low (~10 max). |
| **Column Qualifier** | The actual column name within a family (e.g. `personal_details:name`). Qualifiers are dynamic — you add them at write time, no schema change needed. |
| **Cell** | The `{value, timestamp}` at a coordinate. Values are raw **byte arrays** — HBase is typeless. |
| **Version / Timestamp** | Each cell keeps N versions (default configurable) keyed by timestamp; a `get` returns the latest unless you ask for more. |

The three coordinates that locate a piece of data: **1) Row Key, 2) Column Family, 3) Column Qualifier** (plus timestamp to pick a version). Example for a "John Smith" name cell: `["John Smith userID", "info", "name"]`.

### CAP positioning — HBase is **CP**
On the CAP triangle HBase chooses **Consistency + Partition-tolerance** over Availability. Reads/writes for a region go through exactly one RegionServer, so you always read the latest committed value (**strong consistency**), but if that RegionServer/partition is unavailable, that region is briefly unavailable until reassigned. Contrast: **Cassandra is AP** (eventually consistent, tunable, always writable).

### Compaction
- **Minor compaction** — folds several small HFiles into a larger one. Lightweight, frequent.
- **Major compaction** — merges **all** HFiles of a column family in a region into a **single** HFile. Expensive, infrequent, can be triggered manually. **Tombstones and expired/old versions are physically purged only during major compaction** (HFiles are immutable, so deletes just write a tombstone until then).

### Region splitting
A table starts as one **Region**. As it grows past `hbase.hregion.max.filesize`, the region **auto-splits** at the middle row key into two daughter regions, which can be redistributed across RegionServers. This is how HBase scales horizontally. You can also **pre-split** at create time to avoid a single hot region on a new table.

### Row-key design & hotspotting
Because rows are sorted by key and served by the region owning that key range, **monotonically increasing keys (timestamps, sequence IDs) are an anti-pattern** — all writes hit the *last* region → one hot RegionServer. Mitigations:
- **Salting** — prefix the key with a small hash/bucket (`(hash(key) % N) + "_" + key`) to spread writes across N regions.
- **Hashing** — replace the key with its hash (loses range-scan ability).
- **Field swap / promotion** — move the timestamp to a secondary position in a composite key (e.g. `userId#timestamp` instead of `timestamp`), or promote another field into the key. Trade-off: you can only range-scan on the swapped/promoted field.
- **Reversing** — reverse a monotonically increasing key so the fast-changing part comes first.

## Architecture

```
                         +------------------+
                         |    ZooKeeper     |  (ensemble, quorum)
                         |  - liveness      |
                         |  - active master |
                         |  - hbase:meta loc|
                         +--------+---------+
                                  |
             +--------------------+--------------------+
             |                                         |
        +----+-----+                          +--------+--------+
        | HMaster  |  (DDL, region assign,    |  Client         |
        | (+backup)|   load balance, failover)|  1. ask ZK->meta|
        +----+-----+                          |  2. read meta   |
             | assigns regions                |  3. talk direct |
             v                                +--------+--------+
   +---------+-----------+   +-----------------+       | cached route
   |   RegionServer 1    |   |  RegionServer 2 | <-----+
   |  (runs on DataNode) |   |                 |
   |  +---------------+   |   |  +-----------+  |
   |  | Region A      |   |   |  | Region B  |  |
   |  |  MemStore(/CF)|   |   |  |  ...      |  |
   |  |  BlockCache   |   |   |  +-----------+  |
   |  +---------------+   |   |                 |
   |   WAL (HLog)         |   |   WAL (HLog)    |
   +----------+----------+    +--------+--------+
              |  flush/read HFiles     |
              v                        v
   +-------------------------------------------------+
   |                     HDFS                         |
   |  /hbase/data/<ns>/<table>/<region>/<CF>/HFiles   |
   |  /hbase/WALs/...                                  |
   +-------------------------------------------------+
```

**Components**
- **HMaster** — master server. Handles DDL (create/alter/drop), assigns regions to RegionServers, load-balances, and drives failover. Runs (typically) on the NameNode; supports backup masters. Not on the read/write hot path.
- **RegionServer (HRegionServer)** — serves and manages regions; handles all client reads/writes. Runs on DataNodes. Hosts MemStore, BlockCache, WAL.
- **Region** — a contiguous, sorted range of rows of one table. Unit of distribution and load balancing.
- **MemStore** — in-memory write buffer, **one per column family per region**. Flushed to a new HFile when it fills (`hbase.hregion.memstore.flush.size`).
- **HFile** — immutable on-disk storage file on HDFS. Belongs to one CF; a CF can have many HFiles; one HFile never mixes CFs. Laid out as blocks + a block index.
- **WAL (HLog)** — write-ahead log on HDFS. Every edit is appended here **before** it's acked, so a MemStore lost in a crash can be **replayed** from the WAL. One WAL per RegionServer.
- **BlockCache** — in-memory LRU read cache of HFile blocks (per CF). Block size default 64 KB, configured per CF.
- **ZooKeeper** — distributed coordination. Tracks RegionServer liveness (ephemeral znodes), elects/locates the **active HMaster**, holds the location of the **`hbase:meta`** table, and handles failure/partition detection. HBase cannot run without it.
- **META (`hbase:meta`)** — system catalog table mapping **region → RegionServer** and row-key ranges. Clients read it (location cached) to route requests directly to the right RegionServer.

### Write path
1. Client sends `put`.
2. Edit appended to the **WAL** (durability).
3. Edit written to the **MemStore** (in-memory).
4. Write acked once **both** succeed.
5. When MemStore fills → **flush** creates a new immutable **HFile**; WAL entries for flushed data can be recycled.

### Read path — reconcile from 3 places
To return a complete, current row, HBase checks in order: **1) MemStore** (unflushed edits) → **2) BlockCache** (recently read blocks) → **3) HFiles** on disk (a row can span multiple HFiles, so all candidate HFiles are read and merged). Deleted values are masked by tombstones until major compaction removes them.

### Deletes
`delete` does **not** remove data immediately — it writes a **tombstone** marker. The value stops appearing in `get`/`scan`; the bytes are reclaimed at the next **major compaction**.

## Hands-on / Commands / Code

### Starting the shell & services
```bash
# start the required daemons if list/errors fail
sudo service hbase-master restart
sudo service hbase-regionserver restart
sudo service --status-all          # verify master + regionserver are running

hbase shell                        # connect (case-sensitive; no semicolons needed)
list                               # list all tables
```

### DDL — create / describe / drop
```ruby
# create 'table', 'cf1', 'cf2', ...   (at least one column family required)
create 'students','personal_details','contact_details','marks'

describe 'students'
exists 'students'

# to drop, you must disable first (disable flushes MemStore -> HFile on HDFS)
disable 'students'
drop 'students'
```

### DML — put / get / scan / delete
```ruby
# put 'table','rowkey','cf:qualifier','value'
put 'students','student1','personal_details:name','shubham'
put 'students','student1','personal_details:email','shubham@gmail.com'

scan 'students'                                              # all rows
get  'students','student1'                                  # one row
get  'students','student1',{COLUMN => 'personal_details'}   # one column family
get  'students','student1',{COLUMN => 'personal_details:name'} # one column

delete 'students','student1','personal_details:email'       # tombstone one cell
count  'students'                                            # row count
```

### Scans with ranges & limits
```ruby
scan 'census', {COLUMNS => ['personal:name']}
scan 'census', {COLUMNS => ['personal:name'], LIMIT => 1}
scan 'census', {COLUMNS => ['personal:name'], LIMIT => 3, STARTROW => "2"}
scan 'census', {COLUMNS => ['personal:name'], STARTROW => "2", STOPROW => "3"}
# STARTROW is inclusive, STOPROW is exclusive
```

### Filters
Filters take a **logical operator** and a **comparator** (`binary:`, `substring:`, `regexstring:`, ...).
```ruby
scan 'census', {FILTER => "ValueFilter(=, 'binary:Maria')"}         # match on VALUE
scan 'census', {FILTER => "QualifierFilter(=, 'substring:Name')"}   # match on COLUMN
scan 'census', {FILTER => "FamilyFilter(=, 'substring:professional')"} # match on FAMILY
# combine: PrefixFilter, SingleColumnValueFilter, RowFilter, "AND"/"OR"
```

### Where the data lives on HDFS
```bash
# one directory per column family under the region directory
hadoop fs -ls /hbase/data/default/census/<REGION_ENCODED_ID>/personal
hadoop fs -ls /hbase/data/default/census/<REGION_ENCODED_ID>/professional
# nothing visible until MemStore is flushed (e.g. via disable)
```

### Java client (Get / Put / Delete / Scan / Increment)
```java
Configuration myConf = HBaseConfiguration.create();
HTableInterface usersTable = new HTable(myConf, "users");

// all data is stored as raw byte[]
Put p = new Put(Bytes.toBytes("John Smith"));
p.add(Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("John Smith"));
usersTable.put(p);

Get g = new Get(Bytes.toBytes("John Smith"));
Result r = usersTable.get(g);

// batch writes efficiently
usersTable.setAutoFlush(false);   // buffer puts client-side
// ... many puts ...
usersTable.flushCommits();        // send buffer; close() also flushes
usersTable.close();
```

### Hive–HBase integration
```sql
-- HBase table managed by Hive: query via Hive (aggregations) AND HBase (fast key lookup)
CREATE TABLE hbase_table_1(key int, value string)
STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
WITH SERDEPROPERTIES ("hbase.columns.mapping" = ":key,cf1:val")
TBLPROPERTIES ("hbase.table.name" = "xyz");
-- Hive sees it as hbase_table_1; HBase sees it as "xyz".
-- Data stored as HFiles in HBase; metadata in Hive.

INSERT OVERWRITE TABLE hbase_table_1 SELECT * FROM pokes WHERE foo = 98;
```
> Note: Hive has no primary key, so a source table can hold duplicate keys — but an HBase table only keeps **unique** row keys (last write wins per key).

### Bulk loading (fast, bypasses write path)
```bash
# 1) generate HFiles with a MapReduce/Spark job (ImportTsv or custom)
hbase org.apache.hadoop.hbase.mapreduce.ImportTsv \
  -Dimporttsv.columns=HBASE_ROW_KEY,cf:name,cf:age \
  -Dimporttsv.bulk.output=/tmp/hfiles  mytable  /input/data.tsv

# 2) atomically move HFiles into the table's regions (no WAL/MemStore, very fast)
hbase org.apache.hadoop.hbase.tool.LoadIncrementalHFiles /tmp/hfiles mytable
```

## Q&A

### Basic
**Q: What is HBase in one line?**
A: A distributed, column-oriented (wide-column) NoSQL database modeled on Google Bigtable, running on top of HDFS to give Hadoop random real-time read/write access.

**Q: Is HBase relational / does it support SQL?**
A: No. It's non-relational and typeless (byte arrays). SQL-ish access exists via **Hive** (batch, MapReduce, not low-latency) or **Apache Phoenix** (a real SQL layer with secondary indexes over HBase).

**Q: Can you create a table without a column family?**
A: No — at least one column family is mandatory because the CF determines how data is physically stored in HDFS. You can add/alter CFs after creation.

**Q: What is the row key?**
A: The unique identifier for a row (like an RDBMS primary key). It defines sort order, co-locates all cells of that row on one server, and every interaction begins with it. There are no secondary/foreign keys.

**Q: Which data type stores column values?**
A: Everything is a raw **byte array** (`byte[]`). HBase does not enforce types.

**Q: Which five operational commands / API classes exist?**
A: **Get, Put, Delete, Scan, Increment.**

### Intermediate
**Q: On a write, where does HBase persist data and why?**
A: Two places — the **WAL (HLog)** and the **MemStore**. The write is complete only after both succeed. WAL gives durability; MemStore serves fast reads/flushes. If a server crashes, unflushed MemStore data is recovered by **replaying the WAL**.

**Q: What is the MemStore?**
A: An in-memory write buffer, **one per column family**, flushed to a **new** HFile when it fills (`hbase.hregion.memstore.flush.size`). It never edits an existing HFile.

**Q: What is an HFile?**
A: The immutable on-disk storage format. It belongs to a single column family; a CF can have many HFiles, but one HFile never spans multiple CFs.

**Q: What is the BlockCache and what is a "block"?**
A: A per-CF in-memory LRU cache of frequently read HFile blocks to avoid disk reads. A **block** is the smallest indexed unit HBase reads from disk in one pass (default **64 KB**, configured per CF). Smaller blocks → bigger index → more memory; larger blocks suit sequential scans.

**Q: When reading, which three places are reconciled?**
A: **MemStore → BlockCache → HFiles** (a row may span multiple HFiles, all of which are read and merged).

**Q: Minor vs major compaction?**
A: Minor folds several small HFiles into one larger HFile (light, frequent). Major merges **all** HFiles of a CF in a region into **one** file (heavy, rare) and is the only time tombstones/old versions are physically purged.

**Q: How does a delete actually work?**
A: It writes a **tombstone** marker; the value disappears from `get`/`scan` immediately but is physically removed only at the next **major compaction** (HFiles are immutable).

**Q: What's the role of ZooKeeper in HBase?**
A: Coordination: tracks RegionServer liveness, detects failures/partitions, elects and locates the active HMaster, stores the location of `hbase:meta`, and brokers client↔RegionServer discovery. HBase can't run without it.

**Q: HMaster vs RegionServer responsibilities?**
A: HMaster does metadata/DDL, region assignment, load balancing, failover (runs on the NameNode; off the hot path). RegionServer serves actual reads/writes for its regions (runs on DataNodes).

### Advanced
**Q: Why can't you iterate a table's rows in reverse order efficiently?**
A: HFiles store each value as `length` then `bytes`. Reverse navigation would require storing lengths twice or a side file. A secondary index is the proper solution; the forward primary path is kept fast.

**Q: Why not store cells > 10 MB?**
A: Large cells bypass the MemStore-LAB on write, can't be cached in the L2 BlockCache on read, and force per-access on-heap allocation → heavy GC pressure on the RegionServer. Rule of thumb: keep blobs in HDFS, store a pointer in HBase (or raise block/region size if you must).

**Q: What is field swap / promotion in row-key design?**
A: Moving a monotonically increasing field (e.g. timestamp) to a secondary position in a composite key, or promoting a column/value into the key, to avoid hotspotting. Downside: you can only range-scan on the swapped/promoted field.

**Q: What is Deferred Log Flush?**
A: By default WAL edits are written immediately. With deferred log flush, WAL edits stay in memory until a flush interval (`hbase.regionserver.optionallogflushinterval`, default 1000 ms) — aggregated/async WAL writes for throughput, at the risk of losing not-yet-flushed edits on a crash. Safer than disabling WAL entirely.

**Q: What is AutoFlush on the client, and why set it false for heavy writes?**
A: With `setAutoFlush(true)` each `put` is sent one-at-a-time. Setting it `false` buffers puts client-side and ships them when the write buffer fills (or on `flushCommits()`/`close()`), drastically cutting RPC overhead for bulk writes.

**Q: Why do RegionServers have "start codes"?**
A: So a crashed-and-recovered server can be told apart from its previous incarnation. Without a start code, a restarted server (same IP:port) couldn't get work until its old lease timed out. The start code lets it begin working immediately on recovery.

**Q: Where does HBase store table data on HDFS?**
A: Under `/hbase/data/<namespace>/<table>/<region>/<column-family>/` — one directory per CF — with HFiles inside, plus `/hbase/WALs/` for logs. Nothing is visible until a MemStore flush occurs.

**Q: What ports does HBase use by default?**
A: Historically master `60000` (RPC) / `60010` (info UI), RegionServer `60020` (RPC) / `60030` (info UI). (Newer versions use `16000/16010/16020/16030`.) Defaults live in `hbase-default.xml`; override in `hbase-site.xml`.

### Scenario-based
**Q: You must ingest millions of IoT events/sec keyed by timestamp. Writes hammer one RegionServer. Fix?**
A: Classic **hotspotting** from a monotonically increasing key. Salt or hash-prefix the row key (`bucket#deviceId#reverse(ts)`), or swap the timestamp into a secondary position, and **pre-split** the table into N regions so writes fan out across RegionServers.

**Q: Analysts need `GROUP BY`/`ORDER BY` on HBase data, but the app needs millisecond key lookups. How?**
A: Create a **Hive-managed HBase table** (`HBaseStorageHandler`). Hive handles the aggregations/MapReduce; HBase serves fast point reads/updates/deletes on the same physical data (HFiles in HBase, metadata in Hive).

**Q: You deleted records but disk usage didn't drop. Why, and how to reclaim?**
A: Deletes only write tombstones; HFiles are immutable. Space is reclaimed at the next **major compaction** — trigger one manually on the region/table (it's expensive, so do it during low-traffic windows).

## Real-World Scenarios

### 1) Real-time serving layer: Spark → HBase → API
**Problem:** A recommendation service must return "top items for user X" in < 20 ms over 2 billion users, refreshed hourly.
**Solution:** A Spark job computes recommendations hourly and writes **HFiles** to HDFS, then `LoadIncrementalHFiles` **bulk-loads** them into an HBase table keyed by `userId` (salted to avoid hotspots), CF `rec:items`. The API does a single `get 'recs', userId` — millisecond latency, no MapReduce. Bulk load bypasses WAL/MemStore so the hourly refresh is cheap.
**Stack:** Spark, HBase, HDFS.

### 2) Clickstream ingestion: Kafka → HBase, analytics via Hive/Phoenix
**Problem:** 500k web events/sec must be stored durably and queried both by session (fast) and in aggregate (reporting).
**Solution:** A Kafka consumer (or Spark Streaming) writes each event to HBase with row key `reverse(sessionId)#eventTs` (reversed to spread writes) and CF `e:*`. WAL guarantees durability. Point lookups by session hit HBase directly; a **Hive-managed HBase table** (or **Phoenix** SQL with a secondary index) serves the analysts' `GROUP BY`/`ORDER BY` reporting without moving the data.
**Stack:** Kafka, Spark Streaming, HBase, Hive/Phoenix.

### 3) Sqoop → HBase for an operational lookup store
**Problem:** A nightly RDBMS export of a 900M-row customer table must become a fast key-lookup store, joinable with clickstream in Hive.
**Solution:** **Sqoop import** straight into HBase (`--hbase-table customers --column-family info --hbase-row-key cust_id`). Then a **Hive external table** over the HBase table lets analysts join customers with events for churn analysis, while the app does `get 'customers', custId` for real-time profile lookups.
**Stack:** Sqoop, HBase, Hive.

### 4) Time-series / OpenTSDB-style metrics with hotspot avoidance
**Problem:** Store server metrics (metric, tags, timestamp → value) so recent-window scans per metric are fast without one hot region.
**Solution:** Row key = `salt(metricId)#metricId#baseHourTs`, one CF `t`, with column qualifiers = per-second offsets within the hour (wide rows). Pre-split by salt bucket. This spreads writes across RegionServers yet keeps a metric's data in a scannable contiguous range. Old data expires via **TTL** on the CF and is purged at major compaction.
**Stack:** HBase, MapReduce/Spark (roll-ups), Grafana/OpenTSDB.

## Cheat Sheet

**Concept**
- HBase = wide-column NoSQL on HDFS, Bigtable clone, **CP** on CAP. Values = `byte[]`.
- Cell coordinates: `(rowKey, family, qualifier, timestamp)`.
- Rows sorted lexicographically by row key; served by the region owning that range.
- Use for billions of rows + random real-time access; **not** for small data, joins, or big transactions.

**Architecture**
- ZooKeeper → liveness + active master + `hbase:meta` location.
- HMaster → DDL, region assignment, balancing, failover (not on hot path).
- RegionServer → serves reads/writes; hosts MemStore, BlockCache, WAL.
- MemStore (per CF) → flush → immutable HFile (per CF). WAL = durability/replay.
- Write: WAL + MemStore. Read: MemStore → BlockCache → HFiles.
- Region auto-splits at max filesize; pre-split hot tables.
- Compaction: minor = merge some HFiles; major = merge all + purge tombstones.

**Shell**
```ruby
create 't','cf'                 list                describe 't'      exists 't'
put 't','r','cf:c','v'          get 't','r'         scan 't'          count 't'
delete 't','r','cf:c'           disable 't'         drop 't'
scan 't',{COLUMNS=>['cf:c'],LIMIT=>3,STARTROW=>"2",STOPROW=>"5"}   # start incl, stop excl
scan 't',{FILTER=>"ValueFilter(=,'binary:X')"}
scan 't',{FILTER=>"QualifierFilter(=,'substring:name')"}
scan 't',{FILTER=>"FamilyFilter(=,'substring:cf')"}
```

**Design rules**
- Avoid monotonically increasing keys → **salt / hash / reverse / field-swap** to prevent hotspotting.
- Keep column families few (~≤10); each CF = own MemStore/HFiles/BlockCache.
- Cells > 10 MB → keep blob in HDFS, pointer in HBase.
- Heavy writes: client `setAutoFlush(false)` + `flushCommits()`; or **bulk-load** HFiles via `LoadIncrementalHFiles`.
- SQL/joins/aggregations → Hive (batch) or **Phoenix** (SQL + secondary indexes). Fast keys → HBase native.
