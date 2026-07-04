# Apache Sqoop — Complete Study Guide

> **Heads-up (2026):** Apache Sqoop was **retired / moved to the Apache Attic in June 2021** and is
> end-of-life. It receives no new releases or security fixes. It is still worth knowing because tons of
> legacy pipelines run on it and it appears in interviews, but for **new** work reach for **Spark JDBC,
> Apache NiFi, Debezium/Kafka Connect, or native cloud connectors** instead (see the last section).

---

## Overview

**Apache Sqoop** ("**SQ**L-to-Had**OOP**") is a command-line tool for **bulk transfer of data between
relational databases (RDBMS) and the Hadoop ecosystem** (HDFS, Hive, HBase, HCatalog, Accumulo).

- **Import** = RDBMS → Hadoop (HDFS / Hive / HBase).
- **Export** = Hadoop (HDFS) → RDBMS.

**Where it fits in a pipeline:** Sqoop is the *ingestion* / *egress* step. A classic batch pattern is
`MySQL/Oracle → (Sqoop import) → HDFS/Hive → (Spark/Hive processing) → (Sqoop export) → MySQL serving table`,
orchestrated by **Oozie or Airflow**.

**When to use it (historically):**
- Nightly/batch bulk loads of whole tables or query results from an OLTP database into a data lake.
- Incremental deltas from a source that has an auto-increment id or a `last_modified` timestamp.
- Pushing curated aggregates back to an RDBMS for BI/serving.

**When NOT to use it:**
- Low-latency / streaming / CDC needs → use **Debezium + Kafka Connect** or NiFi.
- BLOB/CLOB-heavy or complex-join extraction → Sqoop's free-form query support is limited.
- Any **new** project → Sqoop is EOL; use Spark JDBC or a managed connector.

**Key facts to remember:**
- Sqoop generates and submits a **MapReduce (map-only) job** under the hood — parallelism comes from
  multiple **mappers**, not reducers.
- It needs both a **JDBC driver** AND (often) a DB-specific **connector**.
- Default database context is **MySQL**; default file format is **delimited text**.

---

## Core Concepts

### How Sqoop parallelizes (split-by / boundary query / mappers)
Sqoop splits a table into ranges and gives each range to one **mapper** (default **4 mappers**):

1. It picks a **splitting column** — the `--split-by` column, or the **primary key** if not specified.
2. It runs a **boundary query** — by default `SELECT MIN(col), MAX(col) FROM table` — to find the range.
3. It divides `(max - min)` evenly across `--num-mappers` (a.k.a. `-m`), and each mapper pulls its slice
   with a `WHERE col >= lo AND col < hi` clause.

Because of this, **an evenly-distributed, indexed, numeric split column** is critical. Outliers cause
skew — one mapper does all the work while others process 0 rows.

### No primary key? Three options
| Situation | Fix |
|---|---|
| No PK, small table | `-m 1` (single mapper, serial import) |
| No PK but a good numeric column exists | `--split-by <numeric_col>` |
| No PK, want to import-all-tables safely | `--autoreset-to-one-mapper` (uses 1 mapper only for tables without a PK) |
| Must split on text (not recommended) | `-Dorg.apache.sqoop.splitter.allow_text_splitter=true --split-by <text_col>` |

Text splitting converts characters to ASCII/hash values; distribution is uneven and can drop/duplicate
rows, so avoid it.

### target-dir vs warehouse-dir
| Option | Meaning |
|---|---|
| `--target-dir /path` | Exact HDFS directory to write into. One table only. Cannot combine with `--warehouse-dir`. |
| `--warehouse-dir /path` | **Parent** dir; Sqoop creates a sub-dir named after the table (`/path/orders`). Used for `import-all-tables`. |
| *(neither)* | Defaults to `/user/<username>/<table>/`. |

### Incremental import: append vs lastmodified
| Mode | Check column | Catches | Notes |
|---|---|---|---|
| `append` | monotonically increasing id | **new inserts** only | `--last-value` = highest id already loaded |
| `lastmodified` | a date/timestamp column | **inserts AND updates** | needs `--append` (dup rows) or `--merge-key` (dedup) |

`--merge-key <pk>` keeps only the **latest** version of each key (deduplicates the old + new timestamped
rows), so HDFS stays in sync with the source.

### Sqoop jobs & the metastore
A **saved job** stores the command config so you don't retype flags — and critically, it **remembers the
`last-value`** between runs (persists incremental state to the metastore automatically). Job definitions
live in a private repo at `$HOME/.sqoop/` (`metastore.db.script`). A **shared `sqoop-metastore`** lets
multiple/remote users share saved jobs (configured via `sqoop-site.xml` or `--meta-connect`).

### Export & the staging table (all-or-nothing)
Export target table **must already exist**. Each export map task runs in its **own transaction** and
commits periodically, so a failure can leave a **partially-complete export**. To get all-or-nothing:
use `--staging-table` (schema identical to target). Sqoop loads the staging table first, then moves rows
to the real table in a single step only if everything succeeded. `--clear-staging-table` empties it before
each run. Use `--update-key <cols>` for UPSERT-style updates of already-exported rows.

### File formats & compression
- Default: **delimited text** (`--as-textfile`).
- **`--as-sequencefile`** (binary Java classes), also Avro / Parquet in later versions.
- `--compress` / `-z` → gzip (`.gz`). `--compression-codec BZip2Codec` → `.bz2`. `--direct` fast path
  does **not** work with binary formats like SequenceFile.

### Sqoop 1 vs Sqoop 2
| | **Sqoop 1** | **Sqoop 2** |
|---|---|---|
| Architecture | Thick client, CLI only | Client + **server** + REST API / web UI |
| Connectors | On every client | Centralized on the server |
| Security | DB creds on client | Centralized, role-based |
| Adoption | What everyone actually used | Never reached feature parity; not production-recommended |
| Status | Retired 2021 | Retired 2021 |

Both are now EOL. Sqoop 2 never fully replaced Sqoop 1.

---

## Architecture

```
                          SUBMIT (client generates code + MR job)
   +------------------+        |
   |  sqoop CLI       |--------+
   |  (JDBC + conn.)  |        |
   +------------------+        v
          |            +----------------------------+
   1. read table       |        YARN / MapReduce     |
      metadata         |   (MAP-ONLY job, no reduce) |
   2. boundary query   |                            |
      MIN/MAX(split)    |  Mapper1  Mapper2  ...  M4 |
   3. generate ORM      |    |        |          |   |
      Java class        |  JDBC     JDBC       JDBC  |
          |            +----|--------|----------|----+
          v                 v        v          v
   +-------------+     +--------------------------------+
   |   RDBMS     |<--->|  each mapper pulls a range     |
   | MySQL/Oracle|     |  WHERE split_col >=lo AND <hi  |
   +-------------+     +---------------|----------------+
                                       v
                          +----------------------------+
                          |  HDFS / Hive / HBase        |
                          |  part-m-00000, part-m-00001 |
                          +----------------------------+
```

- **No reducers**: import/export are map-only. Output files are `part-m-XXXXX` (m = map).
- **Parallelism = number of mappers**, capped by the cluster's max parallel task slots (asking for 8
  mappers on a 4-slot cluster still runs only 4).
- **YARN** provides fault tolerance; **Kerberos** integration provides authentication.

---

## Hands-on / Commands / Code

### Discovery / eval
```bash
sqoop-list-databases \
  --connect "jdbc:mysql://quickstart.cloudera:3306" \
  --username retail_dba --password cloudera

sqoop-list-tables \
  --connect "jdbc:mysql://quickstart.cloudera:3306/retail_db" \
  --username retail_dba --password cloudera

# Run ad-hoc SQL and preview on the console (great for sampling)
sqoop-eval \
  --connect "jdbc:mysql://10.0.2.15:3306" \
  --username retail_dba --password cloudera \
  --query "select * from retail_db.customers limit 10"
```

### Basic import — with a primary key
```bash
# Exact directory
sqoop import \
  --connect jdbc:mysql://quickstart.cloudera:3306/retail_db \
  --username root --password cloudera \
  --table orders \
  --target-dir /queryresult

# Parent (warehouse) directory -> creates /ordersresult2/orders
sqoop import \
  --connect jdbc:mysql://quickstart.cloudera:3306/retail_db \
  --username root --password cloudera \
  --table orders \
  --warehouse-dir /ordersresult2
```

### Import when there is NO primary key
```bash
# Option A: force a single mapper
sqoop import \
  --connect jdbc:mysql://quickstart.cloudera:3306/trendytech \
  --username root --password cloudera \
  --table people -m 1 \
  --target-dir /peopleresult

# Option B: split on a numeric column
sqoop import \
  --connect jdbc:mysql://quickstart.cloudera:3306/retail_db \
  --username root --password cloudera \
  --table orders_no_primarykey \
  --split-by order_id \
  --warehouse-dir /ordersresult2

# Option C (not recommended): split on a text column
sqoop import \
  -Dorg.apache.sqoop.splitter.allow_text_splitter=true \
  --connect jdbc:mysql://quickstart.cloudera:3306/retail_db \
  --username root --password cloudera \
  --table orders_no_primarykey \
  --split-by "category_name" \
  --warehouse-dir /ordersresult2
```

### import-all-tables + autoreset
```bash
sqoop import-all-tables \
  --connect jdbc:mysql://quickstart.cloudera:3306/retail_db \
  --username retail_dba --password cloudera \
  --as-sequencefile \
  --autoreset-to-one-mapper -m 4 \
  --warehouse-dir /user/cloudera/sqoopdir

# exclude specific tables
sqoop import-all-tables \
  --connect ... --username ... --password ... \
  --exclude-tables Table298,Table123,Table299
```

### Selecting columns / where / boundary query
```bash
sqoop import ... --table customers \
  --columns customer_id,customer_fname,customer_city \
  --warehouse-dir /user/cloudera/customerresult

sqoop import ... --table orders \
  --columns order_id,order_customer_id,order_status \
  --where "order_status in ('complete','closed')" \
  --warehouse-dir /user/cloudera/result199

# Speed up split-range discovery with a custom boundary query
sqoop import ... --table orders \
  --boundary-query "SELECT 1,68883" \
  --warehouse-dir /user/cloudera/boundaryq
```

### Compression, delimiters, nulls, housekeeping
```bash
sqoop import ... --table orders --compress \
  --warehouse-dir /user/cloudera/compresult          # .gz

sqoop import ... --table orders --compression-codec BZip2Codec \
  --warehouse-dir /user/cloudera/bzipcomp            # .bz2

sqoop import ... --table orders \
  --fields-terminated-by '|' --lines-terminated-by ';' \
  --target-dir /user/cloudera/result1234

sqoop import ... --table orders \
  --target-dir /queryresult8 --delete-target-dir     # wipe dir first
sqoop import ... --table orders \
  --target-dir /queryresult8 --append                # add to existing

sqoop import ... --table orders \
  --target-dir /user/cloudera/result1234 \
  --delete-target-dir --null-non-string "-1"         # NULL handling
```

### Free-form query import
```bash
# Must include $CONDITIONS and --target-dir + --split-by.
sqoop import \
  --connect jdbc:mysql://quickstart.cloudera:3306/retail_db \
  --username root --password cloudera \
  --query 'select * from orders where $CONDITIONS AND order_id > 50000' \
  --target-dir /data/orders3 \
  --split-by order_id

# When wrapping the query in DOUBLE quotes, escape as \$CONDITIONS
--query "select * from orders where \$CONDITIONS AND order_id > 50000"
```

### Incremental import
```bash
# APPEND mode (new inserts on an increasing id)
sqoop import ... --table orders --warehouse-dir /data \
  --incremental append --check-column order_id --last-value 0
# next run: --last-value 68883   (from the logs)

# LASTMODIFIED mode (inserts + updates via a date column)
sqoop import ... --table orders --warehouse-dir /data \
  --incremental lastmodified --check-column order_date \
  --last-value '2022-09-22 03:20:09' --append

# Keep only the latest version of each key (dedup old+new timestamp rows)
sqoop import ... --table orders --warehouse-dir /data \
  --incremental lastmodified --check-column order_date \
  --last-value '2022-09-22 03:20:09' --merge-key order_id
```

### Sqoop job (saved job remembers last-value)
```bash
sqoop job --create job_orders \
  -- import \
  --connect jdbc:mysql://quickstart.cloudera:3306/retail_db \
  --username root --password cloudera \
  --table orders --warehouse-dir /data \
  --incremental append --check-column order_id --last-value 0
# NOTE the space between "--" and "import"

sqoop job --list
sqoop job --exec  job_orders     # state auto-saved to metastore
sqoop job --show  job_orders     # shows incremental.last.value
sqoop job --delete job_orders
# override a param at exec time:
sqoop job --exec job_orders -- --last-value 70000
```

### Password security
```bash
# 1) Interactive prompt
sqoop-list-databases --connect "..." --username retail_dba -P

# 2) Password file (enables fully-automated jobs)
echo -n "cloudera" >> .password-file
sqoop job --create job_orders -- import ... \
  --password-file file:///home/cloudera/.password-file ...
# file:// = local FS; omit it and Sqoop expects the file in HDFS.

# 3) Encrypted alias via Hadoop credential store (JCEKS)
hadoop credential create mysql.banking.password \
  -provider jceks://hdfs/user/cloudera/mysql.password.jceks
sqoop eval \
  -Dhadoop.security.credential.provider.path=jceks://hdfs/user/cloudera/mysql.password.jceks \
  --connect jdbc:mysql://quickstart.cloudera:3306/retail_db \
  --username root --password-alias mysql.banking.password \
  --query "select count(*) from orders"
```

### Import into Hive
```bash
sqoop import \
  --connect jdbc:mysql://quickstart.cloudera:3306/retail_db \
  --username root --password cloudera \
  --table orders \
  --hive-import --hive-table orders_new --verbose
# --hive-overwrite replaces an existing table.
# Preserve NULLs correctly (Hive uses \N):
#   --null-string '\\N' --null-non-string '\\N'

# Just create the Hive schema (no data)
sqoop create-hive-table ... --table orders --hive-table emps
```

### Import into HBase
```bash
sqoop import ... --table customers \
  --hbase-table customers_hbase \
  --column-family cf \
  --hbase-row-key customer_id \
  --hbase-create-table
# row key defaults to split-by col, else the PK. Table+family must exist
# unless --hbase-create-table. Rows that are all-NULL are dropped by HBase.
```

### Export (HDFS → RDBMS)
```bash
# Target table must exist first.
sqoop export \
  --connect jdbc:mysql://quickstart.cloudera:3306/banking \
  --username root --password cloudera \
  --table card_transactions \
  --export-dir /data/card_trans.csv \
  --fields-terminated-by ","

# All-or-nothing with a staging table
sqoop export ... --table card_transactions \
  --staging-table card_transactions_stage \
  --clear-staging-table \
  --export-dir /data/card_trans.csv --fields-terminated-by ","

# Update already-exported rows (UPSERT)
sqoop export ... --table card_transactions \
  --update-key card_id,transaction_dt \
  --update-mode allowinsert \
  --export-dir /data/card_trans.csv
```

### Handy extras
```bash
sqoop version
sqoop help
sqoop help import
sqoop import ... --validate          # compares source vs target ROW COUNTS
sqoop import ... --direct            # mysqldump fast path (MySQL/PostgreSQL)
sqoop import ... --verbose           # more logs
# redirect logs:  ... 1>query.out 2>query.err
```

---

## Q&A

### Basic
**Q: What is Apache Sqoop?**
A: A CLI tool for bulk transferring data between relational databases and Hadoop (HDFS/Hive/HBase).
"Import" = RDBMS→Hadoop, "Export" = Hadoop→RDBMS. Under the hood it generates a map-only MapReduce job.

**Q: Import vs Export direction?**
A: **Import** pulls FROM the RDBMS INTO Hadoop. **Export** pushes FROM HDFS BACK TO the RDBMS. The export
target table must already exist.

**Q: What is the default file format and default database?**
A: Default file format is **delimited text** (`--as-textfile`); the other built-in is **SequenceFile**
(`--as-sequencefile`). The default database vendor context is **MySQL**.

**Q: What's the difference between `--target-dir` and `--warehouse-dir`?**
A: `--target-dir` is the exact output directory (single table). `--warehouse-dir` is a parent directory
under which Sqoop creates a sub-directory named after the table — used with `import-all-tables`.

**Q: How many mappers does Sqoop use by default?**
A: **4**. Change it with `-m` / `--num-mappers`. There are **no reducers** (map-only jobs).

**Q: Is Sqoop the same as `distcp`?**
A: No. Both submit parallel map-only jobs, but `distcp` copies **files** between filesystems/clusters,
while Sqoop moves **records** between an RDBMS and Hadoop services.

**Q: Is a JDBC driver enough to connect?**
A: No — Sqoop needs the **JDBC driver AND a connector** for the database.

### Intermediate
**Q: What does `--split-by` do and why does it matter?**
A: It names the column Sqoop uses to divide the table into ranges, one per mapper. A well-distributed,
indexed, numeric column gives balanced parallelism; a skewed column overloads one mapper.

**Q: You have no primary key. How do you import?**
A: Use `-m 1` (serial), or `--split-by <good numeric col>`, or `--autoreset-to-one-mapper` (which forces
1 mapper only for PK-less tables during import-all-tables).

**Q: What is a boundary query and when do you customize it?**
A: Sqoop runs `SELECT MIN(col),MAX(col)` to find split ranges. If that's slow or the min/max are known,
supply `--boundary-query "SELECT 1,68883"` so the range is fixed before the main job launches.

**Q: append vs lastmodified incremental modes?**
A: `append` catches only new **inserts** using an increasing id + `--last-value`. `lastmodified` uses a
date column and catches **inserts and updates** (use `--merge-key` to dedup).

**Q: How does a saved Sqoop job help with incrementals?**
A: It stores the config AND auto-persists `incremental.last.value` in the metastore, so the next
`--exec` picks up exactly where the last run stopped — no manual `--last-value` bookkeeping.

**Q: You asked for 8 mappers but only 4 ran. Why?**
A: The MapReduce/YARN cluster is capped at 4 parallel task slots. Requested mappers can be ≤ the cluster
limit, not more.

**Q: How do you import a free-form SQL query?**
A: Use `--query` with the mandatory `$CONDITIONS` token, plus `--target-dir` and `--split-by`. In
double-quotes, escape it as `\$CONDITIONS` so the shell doesn't expand it.

**Q: How do you handle NULLs correctly when importing to Hive?**
A: Add `--null-string '\\N' --null-non-string '\\N'` on import (and `--input-null-*` on export), because
Hive represents NULL as `\N`, not the string `null`.

### Advanced
**Q: What's the purpose of a staging table on export, and what if the job fails?**
A: It guarantees **all-or-nothing**. Data lands in the staging table first (schema identical to target),
then moves to the real table only on full success. If a plain export (no staging) fails, committed map
tasks leave the target **partially loaded**; with a staging table the target is untouched and the staging
table holds the partial data — clear it with `--clear-staging-table` before rerunning.

**Q: How do you update rows already present in the export target?**
A: `--update-key <comma-separated cols>` builds an UPDATE ... WHERE on those columns; add
`--update-mode allowinsert` for UPSERT behaviour (insert new + update existing).

**Q: What does `--merge-key` do?**
A: In `lastmodified` incremental imports it merges old and new rows by key, keeping only the **latest**
version — it dedups *keys*, it does not merge *files* (use `hadoop fs -getmerge` for that).

**Q: What is the Sqoop metastore?**
A: A shared metadata repository where saved jobs live. Locally it's `$HOME/.sqoop/`; a shared
`sqoop-metastore` (pointed to via `sqoop-site.xml` or `--meta-connect`) lets multiple/remote users share
and run saved jobs.

**Q: Password options and their trade-offs?**
A: `-P` prompts interactively (blocks automation); `--password-file file:///...` reads a file (enables
fully automated jobs); `--password-alias` with a Hadoop **JCEKS** credential store keeps the password
**encrypted**. Never hardcode `--password` in production scripts.

**Q: Why can't you use `--direct` with SequenceFiles or BLOB/CLOB?**
A: `--direct` uses native DB utilities (e.g. `mysqldump`) that emit text, not binary Hadoop formats;
and large-object import requires the JDBC path, not the direct fast path.

**Q: You imported to HBase but got fewer rows than expected. Why?**
A: HBase cannot store a row where **all** column values are NULL, so all-NULL records are dropped on
import.

**Q: How is Sqoop scheduled in production?**
A: With **Oozie** (built-in Sqoop action) or **Apache Airflow**.

### Scenario-based
**Q: You must import employees who joined after 2012-11-09. Command?**
A: `sqoop import --connect jdbc:mysql://host/dbname --table EMPLOYEES --where "start_date > '2012-11-09'"`.

**Q: Source table has valid outliers (ids 1–500 and then 10000–10003). How do you import efficiently?**
A: Don't hide them in a boundary query (that filters them out). Run **two imports** — one for 1–500,
one for 10000–10003 — so each set is evenly split across mappers and the job stays fast.

**Q: 300 tables, import all except three. How?**
A: `sqoop import-all-tables --exclude-tables Table298,Table123,Table299 ...`.

**Q: A big export failed mid-way. Was the target corrupted? How to rerun cleanly?**
A: Without staging, the target may be partially loaded (each mapper commits its own transaction). Use a
`--staging-table` + `--clear-staging-table` so the target is only touched atomically, and the staging
table is wiped before each rerun.

---

## Real-World Scenarios

### 1) Nightly RDBMS → Hive lake, orchestrated by Airflow
**Problem:** A MySQL `orders` table grows daily; analysts need it in Hive with only new/changed rows
loaded each night.
**Solution:** Create a **saved Sqoop job** in `lastmodified` incremental mode with `--merge-key order_id`
and `--hive-import`. Schedule `sqoop job --exec nightly_orders` from an **Airflow** `BashOperator` (or
Oozie Sqoop action). The metastore remembers `last-value`, so each run pulls only the delta and merges it,
keeping Hive in sync. Downstream **Spark**/Hive SQL aggregates for reporting.
**Stack:** Sqoop, Hive, Airflow (Oozie), HDFS.

### 2) Curated aggregates → MySQL serving table (safe export)
**Problem:** A Spark job writes daily KPIs to HDFS; a dashboard reads them from MySQL. A failed load must
never leave the serving table half-updated.
**Solution:** Spark writes delimited output to `/kpis/date=.../`. Sqoop **export** with
`--staging-table kpis_stage --clear-staging-table` guarantees all-or-nothing; `--update-key kpi_date`
+ `--update-mode allowinsert` upserts today's row. Orchestrated by Airflow with a retry.
**Stack:** Spark, Sqoop, MySQL, Airflow.

### 3) One-time bulk lift into HBase for random-access lookups
**Problem:** A customer profile table in Oracle must serve point lookups by `customer_id` at low latency.
**Solution:** `sqoop import --hbase-table customers --column-family cf --hbase-row-key customer_id
--hbase-create-table`. Each source row becomes an HBase Put keyed by `customer_id`. Remember: all-NULL
rows are silently dropped, so verify counts. Hive external tables over the same HBase table give SQL
access for analysts.
**Stack:** Sqoop, HBase, Hive, Oracle.

### 4) Modernization: replace a Sqoop pipeline with Spark JDBC
**Problem:** The Sqoop-based nightly import is EOL and the team is on a Spark/cloud platform.
**Solution:** Replace `sqoop import` with a **Spark** `read.format("jdbc")` job using
`partitionColumn`/`lowerBound`/`upperBound`/`numPartitions` (the direct analog of `--split-by`/boundary
query) writing Parquet to the lake. For CDC/near-real-time, use **Debezium + Kafka Connect** instead of
nightly batch. Orchestrate with Airflow.
**Stack:** Spark JDBC, Parquet, Debezium/Kafka, Airflow.

---

## Cheat Sheet

**Direction**
- Import = RDBMS → Hadoop · Export = HDFS → RDBMS (target table must pre-exist).

**Parallelism**
- `-m` / `--num-mappers` (default 4) · map-only, output `part-m-XXXXX`.
- `--split-by <col>` chooses split column (defaults to PK) · `--boundary-query "SELECT min,max"`.
- No PK → `-m 1` | `--split-by numeric` | `--autoreset-to-one-mapper`.

**Destinations / dirs**
- `--target-dir` (exact) · `--warehouse-dir` (parent, creates `/parent/<table>`).
- `--delete-target-dir` · `--append`.

**Filtering**
- `--columns a,b,c` · `--where "..."` · `--query "... \$CONDITIONS ..."` (needs `--split-by` + `--target-dir`).
- `--exclude-tables t1,t2` (with `import-all-tables`).

**Incremental**
- `--incremental append --check-column <id> --last-value <n>` (inserts).
- `--incremental lastmodified --check-column <date> --last-value '<ts>'` + `--append` or `--merge-key <pk>`.

**Jobs / metastore**
- `sqoop job --create <name> -- import ...` (mind the space after `--`).
- `--list` / `--exec` / `--show` / `--delete` · state auto-saved to `$HOME/.sqoop/`.

**Export safety**
- `--staging-table <t> --clear-staging-table` (all-or-nothing).
- `--update-key <cols>` + `--update-mode allowinsert` (upsert).

**Format / compression**
- `--as-textfile` (default) · `--as-sequencefile` · `--compress`/`-z` (gzip) · `--compression-codec BZip2Codec`.

**Security**
- `-P` (prompt) · `--password-file file:///...` (automated) · `--password-alias` + JCEKS (encrypted).

**Utility**
- `sqoop-list-databases` / `-list-tables` / `-eval` · `--validate` (row-count check) · `--direct` (MySQL/PG fast path) · `--verbose`.

**Destinations supported:** HDFS · Hive · HBase · HCatalog · Accumulo.
**RDBMS supported:** MySQL · PostgreSQL · Oracle · SQL Server · Netezza · Teradata.

**Remember (2026):** Sqoop is **retired/EOL** → for new work use **Spark JDBC · NiFi · Debezium+Kafka
Connect · native cloud connectors**.
