window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "sqoop",
    level: "beginner",
    title: "Which direction? Getting a MySQL table into HDFS",
    problem: "You have a <code>customers</code> table in MySQL and need a raw copy of it landed in HDFS at <code>/raw/customers</code> so a Hive team can build tables over it. Which Sqoop verb do you run, and what's the one directory flag that puts the files exactly where they asked?",
    solution: "This is an <b>import</b> (RDBMS → Hadoop; export is the reverse and needs a pre-existing target table). Use <code>sqoop import --table customers --target-dir /raw/customers</code>. <ul><li><code>--target-dir</code> writes to that <b>exact</b> path (one table only).</li><li><code>--warehouse-dir</code> would instead treat the path as a <b>parent</b> and create <code>/raw/customers/customers</code> — a subtle off-by-one-directory bug.</li></ul>Sqoop generates a map-only MapReduce job (default 4 mappers) producing <code>part-m-XXXXX</code> files. Remember Sqoop needs both a JDBC driver <b>and</b> a connector, not just the driver.",
    stack: ["Sqoop", "MySQL", "HDFS"]
  },
  {
    topic: "sqoop",
    level: "beginner",
    title: "Small lookup table, no primary key",
    problem: "A 3,000-row <code>country_codes</code> reference table has no primary key. Your first import fails with <i>\"Import failed: No primary key could be found... Please specify one with --split-by or perform a sequential import with '-m 1'.\"</i> It's a tiny table. What's the simplest correct fix?",
    solution: "For a table this small, force a serial import with <b><code>-m 1</code></b>. With one mapper there's no split column needed and no parallelism to gain on 3,000 rows anyway. The alternatives — <code>--split-by</code> on some numeric column, or <code>--autoreset-to-one-mapper</code> (which auto-drops to one mapper only for PK-less tables, handy inside <code>import-all-tables</code>) — are for cases where you want the rest of a batch parallelized. Do <b>not</b> reach for text-column splitting here; splitting on strings is unreliable and can drop or duplicate rows.",
    stack: ["Sqoop", "MySQL", "HDFS"]
  },
  {
    topic: "sqoop",
    level: "beginner",
    title: "Only the new orders each night",
    problem: "An <code>orders</code> table gets thousands of new rows daily, each with an auto-incrementing <code>order_id</code>. Yesterday's import stopped at <code>order_id</code> 68883. Rows are only ever <b>inserted</b>, never updated. How do you pull only the new rows tonight without re-scanning the whole table?",
    solution: "Use <b>incremental append</b> mode keyed on the monotonically-increasing id: <code>--incremental append --check-column order_id --last-value 68883</code>. Sqoop imports only rows with <code>order_id &gt; 68883</code>. Because the data is insert-only, <code>append</code> is exactly right — <code>lastmodified</code> is for when rows also get <b>updated</b> (it keys on a timestamp). The gotcha is manually tracking 68883; the clean answer is to wrap this in a <b>saved Sqoop job</b>, which persists <code>incremental.last.value</code> for you.",
    stack: ["Sqoop", "MySQL", "HDFS"]
  },
  {
    topic: "sqoop",
    level: "beginner",
    title: "Land the table directly as a Hive table",
    problem: "Analysts want the imported <code>products</code> table queryable in Hive immediately, not just as raw files they then have to <code>CREATE TABLE</code> over. And they've complained that NULL prices show up as the literal string <code>null</code>. What do you add to the import?",
    solution: "Add <b><code>--hive-import</code></b> — Sqoop generates the <code>CREATE TABLE</code> and <code>LOAD DATA</code> so the table is query-ready; use <code>--hive-overwrite</code> to replace it on reload. Fix the NULL issue with <b><code>--null-string '\\\\N' --null-non-string '\\\\N'</code></b> so Hive's NULL sentinel (<code>\\N</code>) is written instead of the text <code>null</code>. Without those flags Hive treats <code>null</code> as a real string, silently breaking <code>IS NULL</code> filters and aggregates downstream.",
    stack: ["Sqoop", "Hive", "HDFS"]
  },
  {
    topic: "sqoop",
    level: "beginner",
    title: "Don't put the password on the command line",
    problem: "A teammate's automated import has <code>--password cloudera</code> right in the command, and it shows up in <code>ps</code>, shell history, and YARN logs. It must run unattended (no human to type anything). What do you switch to, and what would <code>-P</code> get wrong here?",
    solution: "For unattended jobs use <b><code>--password-file file:///home/svc/.pw</code></b> (the <code>file://</code> prefix means local FS; omit it and Sqoop reads from HDFS). <code>-P</code> is <b>wrong</b> because it prompts interactively and would block an automated/scheduled run. For the strongest option, store the secret in a Hadoop <b>JCEKS</b> credential store and use <code>--password-alias</code> — that keeps it <b>encrypted at rest</b>, unlike a plaintext password file. Never leave <code>--password</code> inline in production.",
    stack: ["Sqoop", "MySQL"]
  },
  {
    topic: "sqoop",
    level: "beginner",
    title: "Push processed results back to MySQL",
    problem: "A batch job wrote a <code>daily_sales</code> summary to <code>/out/daily_sales.csv</code> in HDFS. A web app reads sales from a MySQL table. Your <code>sqoop export</code> fails immediately with a 'table not found' error. What's the rule you forgot?",
    solution: "On <b>export</b> the target table must <b>already exist</b> — Sqoop does not create it. Pre-create the MySQL table with a matching schema, then run <code>sqoop export --table daily_sales --export-dir /out/daily_sales.csv --fields-terminated-by \",\"</code>. Also make sure the delimiter you declare matches the file. Export is the mirror of import (HDFS → RDBMS), and each mapper runs its own transaction — a detail that matters the moment an export fails halfway (see the staging-table scenarios).",
    stack: ["Sqoop", "MySQL", "HDFS"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "sqoop",
    level: "intermediate",
    title: "Skewed split column melts one mapper",
    problem: "An import of a 40M-row <code>events</code> table runs with 8 mappers but takes 6x longer than expected. You watch YARN and see 7 mappers finish in minutes while one runs for an hour. The <code>--split-by</code> column is <code>user_id</code>, and 90% of rows belong to a handful of high-volume users clustered at the top of the id range. What's happening and how do you fix it?",
    solution: "Classic <b>split skew</b>. Sqoop divides <code>MIN..MAX</code> of the split column into equal <b>ranges</b>, not equal <b>row counts</b> — so if rows bunch into one range, that mapper gets almost all the work while the others idle. <ul><li>Switch <code>--split-by</code> to a column that's numeric, indexed, and <b>evenly distributed</b> (often a surrogate PK or a hash).</li><li>Or add an evenly-distributed synthetic split key.</li></ul>Just adding more mappers won't help — it re-slices the same lopsided range. Verify the column is indexed too, or the per-mapper <code>WHERE col&gt;=lo AND col&lt;hi</code> becomes a full scan each.",
    stack: ["Sqoop", "MySQL", "YARN", "HDFS"]
  },
  {
    topic: "sqoop",
    level: "intermediate",
    title: "Boundary query on a huge table is the bottleneck",
    problem: "Before your import even starts pulling data, there's a multi-minute stall. You discover Sqoop's boundary query <code>SELECT MIN(id),MAX(id)</code> is doing a full scan on a 2B-row table because stats are stale, and it runs on the primary before every nightly load. The id range is effectively stable and known. How do you cut this?",
    solution: "Override the auto boundary query with an explicit <b><code>--boundary-query</code></b> that returns the known/fast bounds, e.g. <code>--boundary-query \"SELECT 1, (SELECT MAX(id) FROM events)\"</code> or even hard-coded bounds you refresh occasionally. This skips the expensive <code>MIN</code>/<code>MAX</code> full scan and lets Sqoop divide ranges immediately. <b>Gotcha:</b> if you hard-code bounds that don't cover real min/max, rows outside the range are silently missed — so anchor at least the fast-moving end to <code>MAX(id)</code>, and pair with incremental mode so you're not re-reading old rows anyway.",
    stack: ["Sqoop", "MySQL", "HDFS", "Airflow"]
  },
  {
    topic: "sqoop",
    level: "intermediate",
    title: "Inserts AND updates — keep HDFS deduped",
    problem: "A <code>customers</code> table both gains new rows and has existing rows edited (address changes) throughout the day, tracked by a <code>last_updated</code> timestamp. You need HDFS to reflect the current state each night with <b>one</b> row per customer — no stale duplicates. append mode won't cut it. What's the design?",
    solution: "Use <b>incremental lastmodified</b> on the timestamp: <code>--incremental lastmodified --check-column last_updated --last-value '&lt;prev run&gt;'</code>. That catches inserts <b>and</b> updates. To avoid keeping both old and new versions of an edited row, add <b><code>--merge-key customer_id</code></b> — Sqoop merges old+new and keeps only the <b>latest</b> per key. <ul><li>Without <code>--merge-key</code> (using <code>--append</code>) you'd accumulate duplicate customer rows.</li><li><code>--merge-key</code> dedups by key; it does <b>not</b> merge files (use <code>hadoop fs -getmerge</code> for that).</li></ul>Wrap it as a saved job so <code>last-value</code> is remembered automatically.",
    stack: ["Sqoop", "HDFS", "Hive", "Airflow"]
  },
  {
    topic: "sqoop",
    level: "intermediate",
    title: "Filtered join import: --query vs --table",
    problem: "You need to import only <code>orders</code> joined to <code>customers</code> where the customer is in region 'EU', not a whole table. A colleague wrote a <code>--query</code> with the join but it either errors about a missing token or returns wrong/duplicated counts. What's required, and when should you <i>not</i> use <code>--query</code>?",
    solution: "Free-form <code>--query</code> imports have hard requirements: the SQL <b>must contain the <code>$CONDITIONS</code> token</b> (Sqoop substitutes the per-mapper range there), plus you must supply <code>--target-dir</code> and <code>--split-by</code>. Inside double quotes escape it as <code>\\$CONDITIONS</code> so the shell doesn't expand it. <b>But</b> Sqoop warns that complex queries — joins, sub-queries, ORs — can produce wrong results because <code>$CONDITIONS</code> is spliced into a <code>WHERE</code> per mapper. For a real join, safer options: pre-materialize a DB view and import that with <code>--table</code>, or just import both tables and join in Hive/Spark downstream.",
    stack: ["Sqoop", "MySQL", "Hive", "HDFS"]
  },
  {
    topic: "sqoop",
    level: "intermediate",
    title: "Atomic export to a live serving table",
    problem: "A Spark job writes daily KPIs to HDFS; a dashboard reads them from a MySQL <code>kpis</code> table that users hit all day. Last week an export died halfway and the dashboard showed a mix of yesterday's and today's numbers for an hour. How do you make the export all-or-nothing, and also upsert today's row instead of duplicating it?",
    solution: "The partial-update happened because each Sqoop map task commits its <b>own</b> transaction — a mid-job failure leaves the target half-loaded. Fix with a <b>staging table</b>: <code>--staging-table kpis_stage --clear-staging-table</code>. Sqoop loads staging first and moves rows to the real table only on <b>full success</b>, so the serving table is never partially updated. For the upsert, add <code>--update-key kpi_date --update-mode allowinsert</code> (update existing date, insert if new). Orchestrate under Airflow with a retry so a transient failure just re-runs cleanly.",
    stack: ["Spark", "Sqoop", "MySQL", "Airflow"]
  },
  {
    topic: "sqoop",
    level: "intermediate",
    title: "Import 300 tables, skip a few, and the CDC question",
    problem: "You're onboarding a legacy schema with ~300 tables into the lake. You need all of them except three audit tables, and stakeholders ask whether nightly Sqoop is even the right approach vs. 'that CDC thing.' What's the concrete Sqoop command, and how do you frame the CDC tradeoff?",
    solution: "Use <b><code>sqoop import-all-tables --exclude-tables audit_a,audit_b,audit_c</code></b> with <code>--warehouse-dir</code> (parent dir; Sqoop makes one sub-dir per table) and <code>--autoreset-to-one-mapper</code> so PK-less tables don't error. Framing the tradeoff: <ul><li><b>Sqoop batch</b> = simple, hourly/nightly latency, heavy periodic load on the source, no delete capture.</li><li><b>Debezium CDC</b> = reads the DB transaction log, captures inserts/updates/<b>deletes</b> in near-real-time with low source impact — but adds Kafka/Connect operational complexity.</li></ul>For a one-time bulk lift + slow-changing dims, Sqoop is fine; for real-time or delete-sensitive tables, CDC wins.",
    stack: ["Sqoop", "MySQL", "Debezium", "Kafka"]
  },
  {
    topic: "sqoop",
    level: "intermediate",
    title: "Orchestrating and remembering last-value in Airflow",
    problem: "Your incremental append import is scheduled from Airflow, but engineers keep editing the DAG to hard-code the new <code>--last-value</code> after each run, and once someone pasted a stale value and re-imported a week of data. How should this actually be wired?",
    solution: "Don't track <code>--last-value</code> in the DAG at all. Create a <b>saved Sqoop job</b> (<code>sqoop job --create nightly -- import ... --incremental append --check-column order_id --last-value 0</code>) — mind the space between <code>--</code> and <code>import</code>. The job's metastore auto-persists <code>incremental.last.value</code>, so each run continues exactly where the last stopped. Airflow then just calls <code>sqoop job --exec nightly</code> via a BashOperator (or Oozie's Sqoop action). For multiple/remote runners, point them at a shared <b>sqoop-metastore</b> (<code>--meta-connect</code>) so state is centralized, not stuck in one user's <code>$HOME/.sqoop</code>.",
    stack: ["Sqoop", "Airflow", "MySQL", "HDFS"]
  },
  {
    topic: "sqoop",
    level: "intermediate",
    title: "Compression and the --direct fast path clash",
    problem: "To save HDFS space you add <code>--compress</code> to a MySQL import, and to speed it up someone also adds <code>--direct</code> and asks for SequenceFile output. The job either errors or produces unusable files. There's also a <code>notes</code> CLOB column. Untangle which flags are compatible.",
    solution: "<code>--direct</code> uses native tools (<code>mysqldump</code>) for a faster text path — but it <b>doesn't support binary formats</b> (SequenceFile) or <b>BLOB/CLOB</b> columns, which require the JDBC path. So you can't have <code>--direct</code> + SequenceFile + a CLOB together. Pick a lane: <ul><li>Want compression on delimited text? <code>--compress</code> (gzip <code>.gz</code>) or <code>--compression-codec BZip2Codec</code> — but <b>gzip isn't splittable</b>, hurting downstream parallelism; prefer bzip2/snappy-in-a-container for big files.</li><li>Need the CLOB and SequenceFile? Drop <code>--direct</code> and use the normal JDBC import.</li></ul>",
    stack: ["Sqoop", "MySQL", "HDFS"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "sqoop",
    level: "advanced",
    title: "Row counts don't match after an HBase import",
    problem: "You bulk-import a 12M-row <code>customer_profile</code> table from Oracle into HBase for low-latency point lookups. The source has 12,000,000 rows but <code>count</code> in HBase shows 11,912,340 — ~88K missing. No errors in the logs. The import 'succeeded.' Where did the rows go, and how do you prove it?",
    solution: "HBase <b>cannot store an all-NULL row</b> — a Put with no cell values writes nothing, so rows where every non-rowkey column is NULL are <b>silently dropped</b>. That ~88K is almost certainly all-NULL (or all-NULL-except-rowkey) records. Prove it: <code>SELECT COUNT(*) FROM customer_profile WHERE col1 IS NULL AND col2 IS NULL AND ...</code> on the source; it should match the gap. <b>Fixes:</b> add a non-null marker/sentinel column so every row has at least one cell, or handle those keys separately. General lesson: always reconcile source vs. sink counts — a 'successful' Sqoop job is not a guarantee of completeness for HBase.",
    stack: ["Sqoop", "HBase", "Oracle", "Hive"]
  },
  {
    topic: "sqoop",
    level: "advanced",
    title: "Valid outliers wreck an otherwise even split",
    problem: "A <code>transactions</code> table has ids densely packed 1–500,000, then a few legitimate high-value ids at 9,000,000–9,000,003 (from a migrated legacy system). With <code>--split-by id</code> across 8 mappers, seven mappers get ~1 row and one mapper gets 500K. You can't drop the outliers — they're real. How do you import efficiently without skew?",
    solution: "The min/max range (1..9,000,003) is what Sqoop slices, so 8 equal <b>ranges</b> map to wildly unequal <b>row counts</b>. Don't hide the outliers in a boundary query — that would <b>silently exclude</b> valid rows. Instead run <b>two imports</b>: one for the dense block (<code>--where \"id BETWEEN 1 AND 500000\"</code> or a boundary query on that range, split across all 8 mappers) and a tiny second import for <code>id &gt;= 9000000</code> (with <code>-m 1</code>). Each set is now split evenly. This is the general remedy for <b>sparse valid outliers</b>: partition the key space into dense regions and import each with its own even split.",
    stack: ["Sqoop", "MySQL", "HDFS", "Airflow"]
  },
  {
    topic: "sqoop",
    level: "advanced",
    title: "Nightly Sqoop is hammering the production OLTP primary",
    problem: "Your nightly full-ish import with 20 mappers is causing a lock/IO storm on the production MySQL <b>primary</b> during a window that now overlaps peak traffic, and the DBAs are threatening to pull your access. You still need the data in HDFS by 6am. What levers do you pull, and what's the real long-term fix?",
    solution: "Short-term levers: (1) point Sqoop at a <b>read replica</b>, not the primary; (2) cut mapper count and add <code>--fetch-size</code> tuning so you're not opening 20 heavy parallel scans; (3) switch from full to <b>incremental</b> (append/lastmodified) so you read only the delta; (4) use <code>--boundary-query</code> to avoid the full-scan MIN/MAX; (5) schedule off-peak via Airflow with a strict SLA. <b>Real fix:</b> stop periodically re-scanning an OLTP box — move to <b>log-based CDC (Debezium + Kafka Connect)</b>, which reads the binlog with minimal query load and streams changes continuously, eliminating the batch spike entirely. Sqoop's pull-scan model fundamentally competes with live traffic; CDC doesn't.",
    stack: ["Sqoop", "MySQL", "Debezium", "Kafka", "Airflow"]
  },
  {
    topic: "sqoop",
    level: "advanced",
    title: "Migrating a Sqoop pipeline to Spark JDBC — mapping the knobs",
    problem: "Sqoop is EOL (Apache Attic, 2021) and the team is on a Spark/cloud lakehouse. You must reimplement a partitioned import as a Spark JDBC read writing Parquet — and reviewers want to know exactly which Sqoop concept maps to which Spark option, and where Spark behaves differently.",
    solution: "Direct mappings from <code>sqoop import</code> to <code>spark.read.format(\"jdbc\")</code>: <ul><li><code>--split-by</code> → <b><code>partitionColumn</code></b></li><li><code>--boundary-query</code> MIN/MAX → <b><code>lowerBound</code>/<code>upperBound</code></b> (you supply them; Spark won't auto-query)</li><li><code>-m / --num-mappers</code> → <b><code>numPartitions</code></b></li><li><code>--query</code> → a subquery in <code>dbtable</code> or <code>.option(\"query\", ...)</code></li></ul>Differences to flag: Spark's bounds define <b>partition boundaries only</b>, not a filter — rows outside <code>[lower,upper]</code> still get pulled into the edge partitions, so they're for parallelism, not row selection. Add <code>fetchsize</code>, write <b>Parquet</b> (splittable, columnar) not delimited text, and for near-real-time replace the batch entirely with Debezium CDC. Orchestrate with Airflow.",
    stack: ["Spark", "Debezium", "Kafka", "Airflow"]
  },
  {
    topic: "sqoop",
    level: "advanced",
    title: "Export half-committed and the retry made it worse",
    problem: "A 50M-row export to MySQL failed at ~60%. An engineer simply re-ran the same <code>sqoop export</code>. Now the target has duplicate rows for the first 60% and the DBA reports the table is inconsistent with the source. Reconstruct what went wrong and give a rerun-safe design.",
    solution: "Root cause: without a staging table each map task commits independently, so the first failure left <b>60% committed</b>; the naive re-run then <b>re-inserted</b> those same rows (plain export is INSERT, not idempotent) → duplicates. Rerun-safe design: <ul><li>Use a <b>staging table</b> + <code>--clear-staging-table</code> so the target is only touched atomically and every rerun starts from an empty stage — no partial or double writes.</li><li>Where the target has a key, use <b><code>--update-key ... --update-mode allowinsert</code></b> to make the load idempotent (upsert instead of blind insert).</li></ul>Clean up the current mess by truncating and reloading via staging, or dedup on the key. Wrap in Airflow with retries pointed at the <b>idempotent</b> version so a retry can never double-apply.",
    stack: ["Sqoop", "MySQL", "HDFS", "Airflow"]
  },
  {
    topic: "sqoop",
    level: "advanced",
    title: "'It's just legacy' — when to keep, wrap, or kill Sqoop",
    problem: "You've inherited 40 production Sqoop jobs on an on-prem Hadoop cluster. Leadership wants a migration plan. Some jobs are one-time bulk lifts, some are hourly incrementals off a busy OLTP DB, some feed real-time-ish dashboards that are always 'too stale.' Sqoop is EOL. How do you triage rather than rewrite all 40 blindly?",
    solution: "Triage by <b>latency need and source pressure</b>, not by age: <ul><li><b>One-time / infrequent bulk lifts</b> → lowest priority; leave on Sqoop until convenient, or lift once with Spark JDBC and retire.</li><li><b>Batch incrementals on tolerant sources</b> → migrate to <b>Spark JDBC</b> (Parquet, same partition knobs) on your existing orchestrator; low risk, clear win.</li><li><b>Hourly pulls hammering a hot OLTP DB</b> or <b>'always too stale' dashboards</b> → highest priority; replace with <b>log-based CDC (Debezium + Kafka Connect)</b> to cut source load and get delete-capture + near-real-time.</li></ul>Don't chase feature parity with Sqoop 2 (also EOL, never production-recommended). Sequence the risky/high-value CDC moves behind the easy Spark-JDBC swaps, keep both running in parallel for one cycle, and reconcile row counts before cutting over.",
    stack: ["Sqoop", "Spark", "Debezium", "Kafka", "Airflow"]
  }
);
