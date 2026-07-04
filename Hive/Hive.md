# Apache Hive — Complete Study Guide

## Overview

**Apache Hive** is an open-source data-warehousing and SQL-on-Hadoop system, originally built at Facebook to give non-programmers SQL-like access to data sitting in HDFS. Instead of writing raw MapReduce Java, you write **HQL (Hive Query Language)** and Hive compiles it into a distributed job (MapReduce, Tez, or Spark) that runs across the cluster.

**Where it fits in a pipeline.** Hive is the **batch analytics / warehouse** layer of the Hadoop ecosystem. Raw data lands in HDFS (or S3/ADLS/GCS) — often via Sqoop (RDBMS→HDFS), Kafka/Flume (streaming), or Spark. Hive then imposes a **schema-on-read** table over those files and lets analysts run aggregations, joins, and reports. Output typically feeds BI tools, downstream marts, or ML feature tables.

**When to use it:**
- Large-scale **batch** analytics and ETL/ELT over TB–PB of structured/semi-structured data.
- OLAP-style queries: aggregations, reporting, historical analysis where data is relatively static.
- When you want a SQL interface over existing HDFS/cloud-object-store files without moving data.

**When NOT to use it:**
- **OLTP** — no arbitrary low-latency row updates/deletes, no real transactions historically.
- **Low-latency / real-time** lookups (use HBase, Druid, or a serving DB).
- **Real-time streaming** analytics (use Spark Structured Streaming, Flink).
- Small datasets where a plain RDBMS is simpler and faster.

**Hive vs traditional RDBMS**

| Aspect | Hive | Traditional RDBMS |
|---|---|---|
| Runs on | Distributed Hadoop cluster / cloud object store | Single server or small cluster |
| Schema | **Schema-on-read** (applied at query time) | **Schema-on-write** (enforced at insert) |
| Language | HQL (SQL-like + Hadoop extensions) | Standard SQL |
| Workload | Batch OLAP, high throughput, high latency | OLTP, real-time, low latency |
| Updates/Deletes | Limited (ACID only on ORC + bucketed) | Full support |
| Scale | Petabytes | Gigabytes–low terabytes |
| Data types | Structured + semi-structured | Mostly structured |

---

## Core Concepts

### Data types
- **Primitive:** `TINYINT, SMALLINT, INT, BIGINT, FLOAT, DOUBLE, DECIMAL`; `STRING, VARCHAR, CHAR` (max STRING size ~2 GB); `TIMESTAMP, DATE, INTERVAL`; `BOOLEAN, BINARY`.
- **Complex:** `ARRAY<t>` (ordered, same-type, `col[idx]`), `MAP<k,v>` (key-value, `col['key']`), `STRUCT<f1:t1,...>` (named fields, `col.field`), `UNIONTYPE` (value from any of several types).

### Managed vs External tables

| | Managed (Internal) | External |
|---|---|---|
| Data ownership | Hive owns data + metadata | Hive owns **only metadata** |
| DROP TABLE | Deletes data **and** metadata | Deletes **only** metadata; data stays in HDFS |
| Default location | `hive.metastore.warehouse.dir` → `/user/hive/warehouse` | User-specified `LOCATION` |
| Best for | Temp/staging, Hive-managed lifecycle | Data shared with other apps/tools |
| TRUNCATE | Allowed | Not allowed |

Rule of thumb: if another system also reads/writes the files, use **EXTERNAL** so a `DROP` never destroys shared data.

### Partitioning
Splits a table into subdirectories by column value (e.g. `.../sales/year=2022/month=1/`). A `WHERE year=2022` scans only the matching subdirectory — **partition pruning** — instead of the whole table. Can be multi-level (year → month → day).

- **Static partitioning:** you name the partition when loading; partition values known ahead of time; precise control, but manual per new value.
- **Dynamic partitioning:** Hive derives the partition from the data at insert time; flexible, automates ETL, but higher overhead. Disabled by default; requires `hive.exec.dynamic.partition=true` and `mode=nonstrict`.
- NULL/empty partition keys go to `__HIVE_DEFAULT_PARTITION__`.
- Partition columns are **virtual** — they exist only as directories, not in the data files.
- `LOAD DATA` cannot do dynamic partitioning; use `INSERT ... SELECT`.
- Manually-created partition dirs aren't visible until `MSCK REPAIR TABLE` (metastore consistency check) or an explicit `ADD PARTITION`.

### Bucketing (clustering)
When partitions are still too big, **bucketing** hashes a column into a fixed number of files: `CLUSTERED BY (id) INTO N BUCKETS`. `hash(col) % N` decides the bucket, so equal keys land together. Benefits: efficient **map-side / SMB joins**, better **sampling**, more even distribution (fights skew). `LOAD DATA` can't populate buckets — MR must do the distribution, so use `INSERT`. You cannot bucket on a partition column.

### File formats

| Format | Type | Notes |
|---|---|---|
| **TextFile** | Row, plain text | Default; human-readable; no compression by default |
| **SequenceFile** | Row, binary K-V | Splittable, compressible; good for packing many small files |
| **RCFile** | Columnar (legacy) | Predecessor to ORC |
| **ORC** | Columnar | Best with Hive; heavy compression (~75% smaller), predicate push-down, built-in indexes (min/max/sum/count per stripe), only format with full ACID; vectorization only for ORC in Hive |
| **Parquet** | Columnar | Cross-engine (Spark, Impala, Drill); supports complex types; Cloudera-favored |
| **Avro** | Row, binary | Splittable, compressible, **schema evolution** + multi-language support |

ORC ≈ Hortonworks lineage, Parquet ≈ Cloudera lineage. ORC has built-in indexes, which is why native Hive indexing is generally discouraged in favor of ORC.

### SerDe (Serializer/Deserializer)
Hive **does not own** the HDFS file format — a SerDe tells Hive how to parse bytes into columns (deserialize) and back (serialize). File format = *how records are stored*; SerDe = *how a record's fields are encoded/decoded*. Built-ins include `LazySimpleSerDe`, `OpenCSVSerde`, `RegexSerDe`, JSON/Avro/ORC/Parquet SerDes. `RegexSerDe` handles multi-character or irregular delimiters via an `input.regex`. **ObjectInspector** lets Hive introspect the structure of row/column objects regardless of underlying representation.

### Views
Virtual tables defined by a stored `SELECT`. They simplify complex joins/aggregations, add a security abstraction (expose only certain columns/rows), and improve reusability. A view name must be unique among tables/views; **you cannot LOAD/INSERT into a view**.

### UDF / UDAF / UDTF
- **UDF** (User-Defined Function): one row in → one value out (e.g. custom formatting). Extend `UDF`, override `evaluate()`.
- **UDAF** (Aggregate): many rows in → one value out (custom `SUM`/`AVG` style).
- **UDTF** (Table-generating): one row in → many rows/columns out. Built-in example: `explode()` turns an array/map into multiple rows.

### ORDER BY vs SORT BY (and friends)
- **ORDER BY** — total global order; forces **all data through a single reducer**; expensive/OOM-prone on big data.
- **SORT BY** — sorts only within each reducer (partial order), scales across many reducers.
- **DISTRIBUTE BY** — controls which reducer a row goes to (partitioning of the map output).
- **CLUSTER BY** = `DISTRIBUTE BY x SORT BY x` (same column).

### ACID / transactions
Hive supports row-level `INSERT`/`UPDATE`/`DELETE` and `MERGE` **only** when:
- Table is **ORC** + **bucketed** + `TBLPROPERTIES('transactional'='true')`, and `hive.enforce.bucketing=true`.
- **External tables are not supported**; `LOAD` is not supported (use `INSERT INTO`).
- Historically auto-commit — explicit `BEGIN/COMMIT/ROLLBACK` weren't supported. Background **compaction** (minor/major) merges the base + delta files ACID transactions create.

### Indexing
Hive supports **Compact** indexes (good for high-cardinality columns) and **Bitmap** indexes (low-cardinality). In practice, native indexes are **discouraged** — they use a separate table (extra space), slow down writes while building, and **ORC's built-in indexes** usually do the job better.

### Authorization models
- **Storage-based authorization** — permissions derive from underlying HDFS file/dir permissions; coarse-grained; good when many tools share the data.
- **SQL-standard-based authorization** — familiar `GRANT`/`REVOKE` on databases, tables, columns, views with roles; fine-grained; enforced by HiveServer2. (Apache **Ranger** adds centralized, policy-based, column-masking/row-filtering authorization on top.)

### Execution engines
- **MR (MapReduce)** — original engine; disk-heavy, slow; fine for batch ETL/ELT without strict SLA.
- **Tez** — DAG-based; avoids intermediate HDFS writes; big speedup over MR; ad-hoc/interactive simple queries. `set hive.execution.engine=tez;`
- **Spark** — in-memory; best for complex queries and tighter SLA. `set hive.execution.engine=spark;`
- **LLAP** (Live Long And Process) — persistent daemons + caching for sub-second interactive queries.

### Vectorization & CBO
- **Vectorization** — processes **1,024 rows per batch** instead of one row at a time; big speedup on scans/filters/joins/aggregations; ORC-backed in Hive.
- **Cost-Based Optimization (CBO)** — uses table/column **statistics** to pick join order, join type, and parallelism; enabled via `hive.cbo.enable=true` (backed by Apache Calcite).

---

## Architecture

```
        +------------------------------------------------------+
        |                     CLIENTS                           |
        |  Beeline / CLI / JDBC / ODBC / Thrift / Web UI        |
        +-----------------------------+------------------------+
                                      |
                              +-------v--------+
                              |  HiveServer2   |  (Thrift service:
                              |  (HS2)         |   multi-client, auth)
                              +-------+--------+
                                      |
                              +-------v--------+        +------------------+
                              |    DRIVER      |<------>|    METASTORE     |
                              | session, JDBC/ |  meta  | (RDBMS: MySQL/   |
                              | ODBC handles   |        |  Postgres/Derby) |
                              +-------+--------+        | tables, cols,    |
                                      |                 | partitions,      |
                              +-------v--------+        | locations, SerDe |
                              |   COMPILER     |        +------------------+
                              | Parser ->      |
                              | Semantic Anal. ->  Logical plan -> Optimizer (CBO)
                              | -> Physical plan (DAG of MR/Tez/Spark tasks)
                              +-------+--------+
                                      |
                              +-------v--------+
                              | EXECUTION      |  Job scheduler + task tracker
                              | ENGINE         |  (MR / Tez / Spark on YARN)
                              +-------+--------+
                                      |
                              +-------v--------+
                              |   HDFS / S3    |  actual data files
                              | ADLS / GCS     |  (Text/ORC/Parquet/Avro)
                              +----------------+
```

**Components**
- **UI / Clients** — CLI, Beeline, JDBC/ODBC, web UI submit queries.
- **HiveServer2 (HS2)** — Thrift-based service accepting remote clients; multi-client concurrency + authentication.
- **Driver** — receives the query, creates a session handle, drives the JDBC/ODBC-style execute/fetch lifecycle.
- **Compiler (Query Processor)** — Parser → parse tree; Semantic Analyzer → validates + logical plan; Optimizer (CBO) → physical plan = DAG of MR/Tez/Spark tasks. Sub-parts: parser, type checking, logical/physical plan generation, operators, UDF/UDAF, optimizer.
- **Metastore** — central metadata repository in an RDBMS (MySQL/Postgres/Derby): table/column names & types, partitions, bucket count, sort/partition cols, storage location, SerDe, format. Derby (embedded) allows only one session — use MySQL/Postgres for concurrent/production. Configured via `hive-site.xml` (`javax.jdo.option.ConnectionURL`, remote via `hive.metastore.uris` → `thrift://host:9083`).
- **Execution Engine** — schedules and runs the physical plan on the cluster (YARN).

**Query flow:** (1) client submits query → driver; (2) driver → compiler for a plan; (3) compiler requests metadata from metastore; (4) metastore returns metadata; (5) compiler returns plan → driver; (6) driver sends plan to execution engine, which runs the job on HDFS; (7)–(8) results flow back through the engine and driver to the client.

---

## Hands-on / Commands / Code

### Managed vs external tables
```sql
-- Managed / internal
CREATE TABLE employees (
  id   INT,
  name STRING,
  age  INT
)
COMMENT 'Employee details'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/hive/warehouse/employees';

-- External (data survives DROP)
CREATE EXTERNAL TABLE sales (
  id INT, product STRING, price DOUBLE
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/data/sales';
```

### Partitioning
```sql
CREATE TABLE sales (
  sale_id     INT,
  sale_date   TIMESTAMP,
  sale_amount DECIMAL(10,2),
  customer_id INT
)
PARTITIONED BY (year INT, month INT);

-- Static load
LOAD DATA INPATH '/path/to/january-2022-sales.csv'
INTO TABLE sales PARTITION (year=2022, month=1);

-- Query prunes to one partition
SELECT * FROM sales WHERE year=2022;

-- Dynamic partitioning
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;
INSERT OVERWRITE TABLE partitioned_transaction PARTITION (month)
SELECT cust_id, amount, country, month FROM transaction_details;

-- Partition maintenance
SHOW PARTITIONS sales PARTITION(year=2022, month=5, day=1);
ALTER TABLE sales ADD PARTITION (month='Dec') LOCATION '/partitioned_transaction';
MSCK REPAIR TABLE sales;   -- sync metastore with HDFS dirs
```

### Bucketing
```sql
SET hive.enforce.bucketing = true;
CREATE TABLE mytable (id INT, name STRING)
CLUSTERED BY (id) INTO 4 BUCKETS;
INSERT INTO mytable SELECT * FROM source;   -- MR distributes into buckets
```

### Joins
```sql
-- Map-side join (small table into memory)
SET hive.auto.convert.join = true;
SET hive.mapjoin.smalltable.filesize = 25000000;  -- 25 MB default
SELECT /*+ MAPJOIN(small_table) */ *
FROM large_table
JOIN small_table ON large_table.id = small_table.id;

-- Bucket-map join (both bucketed on join key)
SET hive.optimize.bucketmapjoin = true;

-- Sort-Merge-Bucket (SMB) join (bucketed + sorted, same bucket count)
SET hive.input.format=org.apache.hadoop.hive.ql.io.BucketizedHiveInputFormat;
SET hive.optimize.bucketmapjoin = true;
SET hive.optimize.bucketmapjoin.sortedmerge = true;

-- Streaming hint: stream the big table, keep others in memory
SELECT /*+ STREAMTABLE(table1) */ table1.val, table2.val
FROM table1 JOIN table2 ON (table1.key = table2.key1);
```

### Complex types
```sql
CREATE TABLE mobilephones (
  id          STRING,
  title       STRING,
  cost        FLOAT,
  colors      ARRAY<STRING>,
  screen_size ARRAY<FLOAT>,
  features    MAP<STRING, BOOLEAN>,
  information STRUCT<battery:STRING, camera:STRING>
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
COLLECTION ITEMS TERMINATED BY '#'
MAP KEYS TERMINATED BY ':';

SELECT id, colors[0], features['camera'], information.battery FROM mobilephones;
```

### RegexSerDe / OpenCSVSerde (multi-delimiter, CSV)
```sql
-- Multi-delimiter file: linkedin,2900:India|Country
CREATE EXTERNAL TABLE test (c1 STRING, c2 STRING, c3 STRING, c4 STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe'
WITH SERDEPROPERTIES ('input.regex'='^(.*?),(.*?):(.*?)\\|(.*?)$')
LOCATION '/user/input';

-- Built-in CSV SerDe
CREATE EXTERNAL TABLE sample (id INT, first_name STRING, email STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
STORED AS TEXTFILE LOCATION '/tmp/sample';
```

### ACID transactional table + MERGE (SCD-1)
```sql
CREATE TABLE customer_tgt (id INT, name STRING, address STRING)
CLUSTERED BY (id) INTO 4 BUCKETS
STORED AS ORC
TBLPROPERTIES ('transactional'='true');

MERGE INTO customer_tgt tgt
USING customer_stg stg ON tgt.id = stg.id
WHEN MATCHED AND tgt.address <> stg.address THEN
  UPDATE SET tgt.address = stg.address, tgt.last_updated = CURRENT_TIMESTAMP
WHEN NOT MATCHED THEN
  INSERT VALUES (stg.id, stg.name, stg.address, CURRENT_TIMESTAMP);
```

### Load text into an ORC table (two-step)
```sql
CREATE TABLE t_txt (visit_id INT, store_id SMALLINT) STORED AS TEXTFILE;
CREATE TABLE t_orc (visit_id INT, store_id SMALLINT) STORED AS ORC;
LOAD DATA LOCAL INPATH '/home/user/test_details.txt' INTO TABLE t_txt;
INSERT INTO TABLE t_orc SELECT * FROM t_txt;   -- LOAD can't convert format
```

### Performance / session settings
```sql
SET hive.execution.engine=tez;                       -- or spark / mr
SET hive.vectorized.execution.enabled=true;
SET hive.vectorized.execution.reduce.enabled=true;
SET hive.cbo.enable=true;
SET hive.exec.parallel=true;                          -- parallel independent stages
SET mapreduce.job.reduces=10;                         -- fix reducer count
SET hive.cli.print.header=true;                       -- column names in output
SET hive.exec.max.dynamic.partitions.pernode=1000;
TBLPROPERTIES ('skip.header.line.count'='2');         -- skip header rows

-- Useful functions
SELECT CONCAT_WS('-', 'It','is','a','provider');      -- It-is-a-provider
SELECT CAST(price AS FLOAT), REVERSE(name), TRIM(name);
!hadoop fs -ls /user/hive/warehouse/employee;         -- shell from Hive CLI
```

---

## Q&A

### Basic

**Q: What is Apache Hive?**
A: An open-source data-warehouse system on top of Hadoop that lets you query HDFS data with a SQL-like language (HQL). It compiles queries into MapReduce/Tez/Spark jobs and handles structured/semi-structured data at scale.

**Q: Managed vs external table — what's the real difference?**
A: For a managed table Hive owns both data and metadata, so `DROP` deletes the files too. For an external table Hive owns only metadata, so `DROP` removes just the schema and the data stays in HDFS. Use external when other systems share the files.

**Q: What is the Hive Metastore?**
A: A relational database (MySQL/Postgres/Derby) storing all table metadata — names, columns/types, partitions, bucket counts, sort columns, location, format, SerDe. Every DDL updates it, and every query reads it. Embedded Derby allows only one session, so production uses a shared RDBMS.

**Q: What's the default warehouse location?**
A: `hdfs://namenode/user/hive/warehouse`, controlled by `hive.metastore.warehouse.dir`.

**Q: What are the complex data types?**
A: `ARRAY` (ordered same-type), `MAP` (key-value), `STRUCT` (named mixed-type fields), and `UNIONTYPE`.

**Q: Is Hive case-sensitive? Does it support multi-line comments?**
A: Hive identifiers are **case-insensitive**. Multi-line comments are **not** supported in Hive scripts.

**Q: SORT BY vs ORDER BY?**
A: ORDER BY produces a total order but forces all data through a single reducer (slow, OOM-prone). SORT BY sorts within each reducer and scales across many reducers. Prefer SORT BY on large data.

### Intermediate

**Q: How does partitioning speed up queries?**
A: Each partition value becomes its own HDFS subdirectory. A `WHERE` on the partition column scans only the matching subdirectory (partition pruning) instead of the entire table.

**Q: Static vs dynamic partitioning?**
A: Static — you specify the partition value at load time; values known upfront; precise but manual. Dynamic — Hive derives the partition from the data during insert; flexible and automated but higher overhead. Dynamic is off by default; enable with `hive.exec.dynamic.partition=true` and `mode=nonstrict`, and you can't do it with `LOAD DATA`.

**Q: What is bucketing and how does it help?**
A: `CLUSTERED BY (col) INTO N BUCKETS` hashes rows into N files (`hash(col)%N`). Equal keys co-locate, enabling map-side / bucket-map / SMB joins, efficient sampling, and more even distribution against skew. Requires `INSERT` (not `LOAD`) and `hive.enforce.bucketing=true`.

**Q: SerDe vs file format?**
A: File format defines how records are physically stored/retrieved (Text, ORC, Parquet...). SerDe defines how a record's field values are encoded/decoded. They're orthogonal — e.g., a TextFile with RegexSerDe.

**Q: Why is `SELECT *` (or with LIMIT/FILTER) sometimes instant, no MapReduce?**
A: `hive.fetch.task.conversion` lets Hive fetch results directly for simple `SELECT/FILTER/LIMIT` without launching a MapReduce job, cutting latency.

**Q: How do you make a manually-created partition folder visible to Hive?**
A: Run `MSCK REPAIR TABLE tbl` (metastore consistency check) or `ALTER TABLE ... ADD PARTITION`. Note MSCK only *adds* — it won't drop metadata for folders you deleted manually.

**Q: How do you control the number of reducers?**
A: `SET mapreduce.job.reduces=N`; or indirectly via `CLUSTER BY`/`DISTRIBUTE BY` (reducers follow distinct key values); or tune `hive.exec.reducers.bytes.per.reducer`. Align with cluster capacity.

**Q: What are the different indexes in Hive?**
A: Compact (high-cardinality columns) and Bitmap (low-cardinality). Generally discouraged — they cost space and write time; ORC's built-in indexes are usually better.

### Advanced

**Q: When can Hive do UPDATE/DELETE/MERGE (ACID)?**
A: Only when the table is ORC, bucketed, `TBLPROPERTIES('transactional'='true')`, with `hive.enforce.bucketing=true`. External tables and `LOAD` aren't supported (use `INSERT INTO`). Operations auto-commit; background compaction merges base + delta files.

**Q: Explain map-side, bucket-map, and SMB joins.**
A: **Map-side** loads a small table into memory and joins in the mapper — no reduce/shuffle. **Bucket-map** requires both tables bucketed on the join key; each mapper joins matching buckets. **SMB (Sort-Merge-Bucket)** additionally requires the buckets be sorted on the join key and the same bucket count, so a merge-sort join runs entirely in the map phase — best for large-to-large joins.

**Q: Why is ORC good, and how does it differ from Parquet?**
A: ORC stores row groups in columnar layout — heavy compression (~75% reduction), predicate push-down, column pruning, and per-stripe min/max/sum/count indexes to skip blocks. In Hive, vectorization and full ACID are ORC-only, but ORC (older) doesn't handle complex types as well. Parquet is cross-engine (Spark/Impala), supports complex types, and vectorizes under Spark.

**Q: How does Hive handle data skew?**
A: Bucketing for even distribution; dynamic partitioning; sampling to diagnose; skewed-join optimization (separate files for skewed keys + broadcast/map-side for them); and custom UDFs/scripts. `DISTRIBUTE BY` helps spread map output evenly.

**Q: MR vs Tez vs Spark vs LLAP — when to use which?**
A: MR — batch ETL without strict SLA. Tez — DAG execution, faster than MR, for interactive/ad-hoc simple queries. Spark — in-memory, complex queries, tighter SLA. LLAP — persistent daemons + caching for sub-second interactive BI.

**Q: What is vectorization and CBO?**
A: Vectorization processes 1,024 rows per batch instead of one, speeding scans/filters/joins/aggregations (ORC-backed). CBO uses column/table statistics (via Calcite) to choose join order, join type, and parallelism (`hive.cbo.enable=true`).

**Q: Storage-based vs SQL-standard authorization?**
A: Storage-based derives permissions from HDFS file/dir ACLs — coarse, good for multi-tool clusters. SQL-standard uses `GRANT`/`REVOKE` with roles on DB/table/column/view, enforced by HiveServer2 — fine-grained; Apache Ranger extends this with centralized policies, column masking, and row filtering.

**Q: How do you avoid MapReduce entirely?**
A: `SET hive.exec.mode.local.auto=true` (local mode for small data) or rely on `hive.fetch.task.conversion` for trivial selects.

**Q: How do you access HBase from Hive?**
A: Use the Hive-HBase `StorageHandler`; you can then query and join HBase tables with HQL.

### Scenario-based

**Q: 50k rows, monthly-revenue query is slow. How do you fix it?**
A: Partition by month so each query scans only that month. Since you can't partition an existing non-partitioned table in place: create a partitioned table, enable dynamic partitioning (`hive.exec.dynamic.partition=true`, `mode=nonstrict`), and `INSERT OVERWRITE ... PARTITION(month) SELECT ...` from the old table.

**Q: You got "Dynamic partition strict mode requires at least one static partition column." Fix?**
A: `SET hive.exec.dynamic.partition=true; SET hive.exec.dynamic.partition.mode=nonstrict;`

**Q: Lots of tiny CSV files degrade performance. How do you consolidate?**
A: Load them into a staging table, then `INSERT` into a table `STORED AS SEQUENCEFILE` (or ORC) — one packed file replaces many small ones, easing NameNode pressure and improving scan efficiency.

**Q: You have a `.txt` file but need it in an ORC table. How?**
A: `LOAD DATA` only copies bytes, it doesn't transform. Load the text into a `STORED AS TEXTFILE` table, then `INSERT INTO orc_table SELECT * FROM txt_table`.

**Q: JOIN throws out-of-memory. What's the fix?**
A: It's usually join-table ordering — put the **largest** table last (streamed) and smaller tables first (buffered in memory). For LEFT OUTER, consider flipping to RIGHT OUTER, or use `STREAMTABLE`/`MAPJOIN` hints.

**Q: Renaming an external table doesn't rename its HDFS directory. How do you actually move it?**
A: Temporarily set `TBLPROPERTIES('EXTERNAL'='FALSE')` to make it managed, rename (which moves the dir), then set it back to external.

**Q: You need to skip header rows in a text file.**
A: Set `TBLPROPERTIES('skip.header.line.count'='2')` on the table.

---

## Real-World Scenarios

### 1) Sqoop → Hive incremental ingest + partitioned warehouse
**Problem:** Nightly load customer transactions from a MySQL OLTP DB into a Hive warehouse partitioned by day, keeping the raw landing zone separate from the curated ORC table.
**Solution:**
1. `sqoop import --connect jdbc:mysql://.../custdb --table transactions --hive-import --hive-table raw.transactions -m 4` lands data as a managed text table.
2. Create a curated ORC table `curated.transactions PARTITIONED BY (dt STRING) STORED AS ORC`.
3. `SET hive.exec.dynamic.partition.mode=nonstrict;` then `INSERT OVERWRITE TABLE curated.transactions PARTITION(dt) SELECT ..., txn_date AS dt FROM raw.transactions;`
4. Enable Tez + vectorization + CBO for fast downstream reporting; partition pruning + ORC push-down keeps scans cheap.
**Stack:** Sqoop, Hive, HDFS, Tez, ORC.

### 2) Kafka + Spark → Hive analytics table
**Problem:** Clickstream events stream through Kafka; you need them queryable in Hive for daily BI without Hive doing streaming itself.
**Solution:** Spark Structured Streaming consumes Kafka, micro-batches into Parquet files under an external Hive table location partitioned by `event_date`, then runs `MSCK REPAIR TABLE` (or registers partitions) so analysts query fresh partitions in Hive. Hive stays the batch/serving layer; Spark handles the real-time path.
**Stack:** Kafka, Spark, Hive, Parquet, HDFS/S3.

### 3) SCD-Type-1 dimension maintenance with ACID MERGE
**Problem:** Keep a `customer` dimension current (overwrite changed addresses) with correct update semantics.
**Solution:** Build the target as an ORC + bucketed + `transactional=true` table. Land the daily delta in a staging table, then `MERGE INTO customer_tgt USING customer_stg ON id WHEN MATCHED AND address changed THEN UPDATE ... WHEN NOT MATCHED THEN INSERT`. Schedule the whole thing in **Airflow**; run periodic compaction to keep delta files under control.
**Stack:** Hive (ACID/ORC), Airflow, HDFS.

### 4) HBase + Hive for hybrid lookup + analytics
**Problem:** You need low-latency point lookups (customer profile by key) *and* SQL analytics over the same data.
**Solution:** Store the serving copy in HBase for fast key lookups; create a Hive external table via the Hive-HBase `StorageHandler` and join it with large ORC fact tables in Hive for reporting. HBase serves OLTP-style reads; Hive serves the OLAP joins.
**Stack:** HBase, Hive, HDFS.

---

## Cheat Sheet

- **What:** SQL-on-Hadoop batch data warehouse; HQL → MR/Tez/Spark; schema-on-read.
- **Not for:** OLTP, real-time, low-latency, tiny data.
- **Tables:** Managed (Hive owns data, DROP deletes it) vs External (`LOCATION`, DROP keeps data).
- **Partition:** `PARTITIONED BY (col)` → prune with `WHERE`; static (manual) vs dynamic (`hive.exec.dynamic.partition=true`, `mode=nonstrict`); NULLs → `__HIVE_DEFAULT_PARTITION__`; `MSCK REPAIR TABLE` to sync.
- **Bucket:** `CLUSTERED BY (col) INTO N BUCKETS`; `hash%N`; use `INSERT` + `hive.enforce.bucketing=true`; enables map/SMB joins + sampling.
- **Formats:** ORC (Hive default best — compression, push-down, ACID, vectorization), Parquet (cross-engine, complex types), Avro (schema evolution), Text (default), SequenceFile (pack small files).
- **SerDe:** parses bytes↔columns; `RegexSerDe` for odd/multi delimiters; `OpenCSVSerde` for CSV.
- **Joins:** MapJoin `/*+ MAPJOIN(t) */` + `hive.auto.convert.join=true`; bucket-map `hive.optimize.bucketmapjoin=true`; SMB adds `.sortedmerge=true` + `BucketizedHiveInputFormat`. Largest table last / `STREAMTABLE`.
- **Sort:** ORDER BY = 1 reducer (global); SORT BY = per-reducer; DISTRIBUTE BY = routing; CLUSTER BY = DISTRIBUTE+SORT.
- **ACID:** ORC + bucketed + `transactional=true`; INSERT/UPDATE/DELETE/MERGE; no external, no LOAD; compaction merges deltas.
- **Perf:** `hive.execution.engine=tez|spark`; `hive.vectorized.execution.enabled=true` (1024-row batches); `hive.cbo.enable=true`; partition + bucket; ORC; `hive.exec.parallel=true`.
- **Metastore:** RDBMS (MySQL/Postgres; Derby=single-session); `hive.metastore.uris=thrift://host:9083` for remote.
- **Engines:** MR (batch), Tez (interactive), Spark (complex/in-memory), LLAP (sub-second).
- **Auth:** storage-based (HDFS ACLs) vs SQL-standard (GRANT/REVOKE + roles); Ranger for central policies.
- **UDF** 1→1 (extend `UDF`, override `evaluate()`), **UDAF** many→1, **UDTF** 1→many (`explode()`).
- **Handy:** `SET hive.cli.print.header=true;`, `.hiverc` auto-runs on CLI start, `!cmd` runs shell, `CAST(x AS INT)` bad→NULL.
