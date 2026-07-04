window.TOPICS = window.TOPICS || [];
window.TOPICS.push({
  id: "sqoop",
  name: "Apache Sqoop",
  icon: "🔁",
  color: "#f5a623",
  tagline: "Bulk transfer of data between relational databases and Hadoop (import RDBMS→Hadoop, export Hadoop→RDBMS).",
  sections: [
    {
      title: "What Sqoop is & where it fits",
      body: "<b>Sqoop = SQL-to-Hadoop.</b> A CLI tool for <b>bulk transfer</b> between an RDBMS and the Hadoop ecosystem.<ul><li><b>Import</b> = RDBMS → HDFS / Hive / HBase</li><li><b>Export</b> = HDFS → RDBMS (target table must already exist)</li></ul>It sits at the <b>ingestion / egress</b> step of a batch pipeline: <code>MySQL → (import) → HDFS/Hive → process → (export) → MySQL</code>, scheduled by Oozie or Airflow.<br><b>Note (2026):</b> Sqoop is <b>retired / EOL</b> (Apache Attic, 2021). Know it for legacy systems & interviews; use Spark JDBC / NiFi / Debezium for new work."
    },
    {
      title: "How it works: map-only MapReduce",
      body: "Sqoop <b>generates code and submits a MapReduce job</b> — <b>map-only, no reducers</b>. Parallelism comes from multiple <b>mappers</b> (default <b>4</b>), each pulling a range of rows over JDBC. Output files are named <code>part-m-XXXXX</code>. Requesting more mappers than the cluster's parallel-task slots (e.g. 8 on a 4-slot cluster) still runs only 4. Sqoop needs both a <b>JDBC driver</b> and a <b>connector</b> for the database.",
      code: { lang: "bash", src: "sqoop import \\\n  --connect jdbc:mysql://quickstart.cloudera:3306/retail_db \\\n  --username root --password cloudera \\\n  --table orders \\\n  --warehouse-dir /ordersresult2" }
    },
    {
      title: "Splitting: split-by, boundary query, mappers",
      body: "To parallelize, Sqoop: (1) picks a <b>split column</b> (<code>--split-by</code>, else the primary key), (2) runs a <b>boundary query</b> <code>SELECT MIN(col),MAX(col)</code>, (3) divides the range across <code>-m</code> mappers with <code>WHERE col&gt;=lo AND col&lt;hi</code>. A good split column is <b>numeric, indexed, evenly distributed</b> — outliers cause skew (one mapper does all the work). Speed up range discovery with a custom <code>--boundary-query</code>.",
      code: { lang: "bash", src: "sqoop import ... --table orders \\\n  --boundary-query \"SELECT 1,68883\" \\\n  --warehouse-dir /user/cloudera/boundaryq" }
    },
    {
      title: "No primary key? Three options",
      body: "<ul><li><b><code>-m 1</code></b> — single mapper, serial import (small tables).</li><li><b><code>--split-by &lt;numeric_col&gt;</code></b> — pick a good column manually.</li><li><b><code>--autoreset-to-one-mapper</code></b> — uses 1 mapper only for PK-less tables (great with <code>import-all-tables</code>).</li></ul>Splitting on <b>text</b> (<code>-Dorg.apache.sqoop.splitter.allow_text_splitter=true</code>) is <b>not recommended</b>: characters are converted to ASCII/hash, distribution is uneven, rows can be dropped or duplicated.",
      code: { lang: "bash", src: "sqoop import ... --table people -m 1 \\\n  --target-dir /peopleresult\n\nsqoop import ... --table orders_no_primarykey \\\n  --split-by order_id --warehouse-dir /ordersresult2" }
    },
    {
      title: "target-dir vs warehouse-dir",
      body: "<ul><li><b><code>--target-dir /path</code></b>: exact output directory, one table only.</li><li><b><code>--warehouse-dir /path</code></b>: <b>parent</b> dir — Sqoop creates a sub-dir named after the table (<code>/path/orders</code>); used with <code>import-all-tables</code>.</li><li>Neither → defaults to <code>/user/&lt;username&gt;/&lt;table&gt;/</code>.</li></ul>Housekeeping: <code>--delete-target-dir</code> wipes first; <code>--append</code> adds to an existing dir."
    },
    {
      title: "Incremental import",
      body: "Load only the delta each run:<ul><li><b>append</b> — for a monotonically increasing id; catches <b>new inserts</b>. <code>--incremental append --check-column order_id --last-value 0</code>.</li><li><b>lastmodified</b> — for a date/timestamp column; catches <b>inserts AND updates</b>. Add <code>--append</code> (produces dup rows) or <code>--merge-key &lt;pk&gt;</code> (keeps only the latest version per key).</li></ul>",
      code: { lang: "bash", src: "# new inserts\nsqoop import ... --incremental append \\\n  --check-column order_id --last-value 68883\n\n# inserts + updates, deduped\nsqoop import ... --incremental lastmodified \\\n  --check-column order_date \\\n  --last-value '2022-09-22 03:20:09' \\\n  --merge-key order_id" }
    },
    {
      title: "Sqoop jobs & metastore",
      body: "A <b>saved job</b> stores the command AND auto-persists <code>incremental.last.value</code> — so the next run picks up exactly where it stopped, no manual bookkeeping. Definitions live in <code>$HOME/.sqoop/</code>; a shared <b>sqoop-metastore</b> (via <code>sqoop-site.xml</code> / <code>--meta-connect</code>) lets multiple users share jobs. <b>Mind the space</b> between <code>--</code> and <code>import</code>.",
      code: { lang: "bash", src: "sqoop job --create job_orders -- import \\\n  --connect jdbc:mysql://.../retail_db \\\n  --username root --password cloudera \\\n  --table orders --warehouse-dir /data \\\n  --incremental append --check-column order_id --last-value 0\n\nsqoop job --list\nsqoop job --exec  job_orders\nsqoop job --show  job_orders   # incremental.last.value\nsqoop job --delete job_orders" }
    },
    {
      title: "Export & the staging table (all-or-nothing)",
      body: "Export target must <b>already exist</b>. Each map task runs its <b>own transaction</b> and commits periodically — a failure leaves a <b>partial export</b>. To get atomicity, use a <b>staging table</b> (schema identical to target): Sqoop loads it first, then moves rows to the real table only on full success. <code>--clear-staging-table</code> empties it first; <code>--update-key</code> + <code>--update-mode allowinsert</code> does upserts.",
      code: { lang: "bash", src: "sqoop export \\\n  --connect jdbc:mysql://.../banking \\\n  --username root --password cloudera \\\n  --table card_transactions \\\n  --staging-table card_transactions_stage \\\n  --clear-staging-table \\\n  --export-dir /data/card_trans.csv \\\n  --fields-terminated-by \",\"" }
    },
    {
      title: "Import into Hive & HBase",
      body: "<b>Hive:</b> add <code>--hive-import</code> (Sqoop generates CREATE TABLE + LOAD DATA); <code>--hive-overwrite</code> replaces; preserve NULLs with <code>--null-string '\\\\N' --null-non-string '\\\\N'</code>.<br><b>HBase:</b> <code>--hbase-table</code> turns each row into a Put; row key = <code>--hbase-row-key</code> (else split-by/PK); columns go into <code>--column-family</code>; <code>--hbase-create-table</code> creates it. <b>All-NULL rows are dropped</b> by HBase.",
      code: { lang: "bash", src: "sqoop import ... --table orders \\\n  --hive-import --hive-table orders_new\n\nsqoop import ... --table customers \\\n  --hbase-table customers --column-family cf \\\n  --hbase-row-key customer_id --hbase-create-table" }
    },
    {
      title: "Free-form query import",
      body: "Instead of <code>--table/--columns/--where</code>, use <code>--query</code>. It MUST contain the <code>$CONDITIONS</code> token (Sqoop replaces it per-mapper) and requires <code>--target-dir</code> + <code>--split-by</code>. In <b>double</b> quotes escape it as <code>\\$CONDITIONS</code> so the shell doesn't expand it. Limited to simple queries — sub-queries/joins/ORs can give wrong results.",
      code: { lang: "bash", src: "sqoop import ... \\\n  --query 'select * from orders where $CONDITIONS AND order_id > 50000' \\\n  --target-dir /data/orders3 \\\n  --split-by order_id" }
    },
    {
      title: "Password security",
      body: "Never hardcode <code>--password</code> in production.<ul><li><b><code>-P</code></b> — interactive prompt (blocks automation).</li><li><b><code>--password-file file:///...</code></b> — reads a file; enables fully-automated jobs (<code>file://</code>=local FS, omit it → HDFS).</li><li><b><code>--password-alias</code></b> + Hadoop <b>JCEKS</b> credential store — encrypted at rest.</li></ul>",
      code: { lang: "bash", src: "echo -n \"cloudera\" >> .password-file\nsqoop job --create j -- import ... \\\n  --password-file file:///home/cloudera/.password-file\n\nhadoop credential create mysql.pw \\\n  -provider jceks://hdfs/user/cloudera/mysql.jceks\nsqoop eval -Dhadoop.security.credential.provider.path=jceks://hdfs/user/cloudera/mysql.jceks \\\n  ... --password-alias mysql.pw --query \"select count(*) from orders\"" }
    },
    {
      title: "Sqoop 1 vs 2, and what replaces it",
      body: "<b>Sqoop 1</b>: thick CLI client, connectors on every client — what everyone actually used. <b>Sqoop 2</b>: client + server + REST/UI, centralized connectors & security — but never reached feature parity and wasn't production-recommended. <b>Both are EOL (2021).</b><br><b>Modern replacements:</b> <b>Spark JDBC</b> (partitionColumn/lowerBound/upperBound = the split-by analog), <b>Apache NiFi</b>, <b>Debezium + Kafka Connect</b> for CDC/streaming, and native cloud connectors (Glue, Dataflow, ADF)."
    }
  ],
  flashcards: [
    { front: "Sqoop import vs export", back: "Import = RDBMS → Hadoop (HDFS/Hive/HBase). Export = HDFS → RDBMS (target table must pre-exist)." },
    { front: "What kind of job does Sqoop run?", back: "A map-only MapReduce job — no reducers. Output files are part-m-XXXXX." },
    { front: "Default number of mappers", back: "4. Change with -m / --num-mappers. Capped by the cluster's parallel-task slots." },
    { front: "--split-by", back: "Column used to divide the table into ranges (one per mapper). Defaults to the primary key. Should be numeric, indexed, evenly distributed." },
    { front: "Boundary query", back: "SELECT MIN(col),MAX(col) that Sqoop runs to find split ranges. Override with --boundary-query to speed it up or fix the range." },
    { front: "No primary key — options", back: "-m 1 (serial), --split-by <numeric col>, or --autoreset-to-one-mapper." },
    { front: "--target-dir vs --warehouse-dir", back: "target-dir = exact dir (one table). warehouse-dir = parent dir; creates a sub-dir named after the table. Default = /user/<user>/<table>." },
    { front: "Incremental: append vs lastmodified", back: "append = new inserts via increasing id + --last-value. lastmodified = inserts AND updates via a date column." },
    { front: "--merge-key", back: "In lastmodified import, keeps only the LATEST version of each key (dedups keys). It does NOT merge files (use hadoop fs -getmerge)." },
    { front: "What does a saved Sqoop job remember?", back: "The command config AND the incremental last-value, persisted in the metastore ($HOME/.sqoop/)." },
    { front: "Sqoop metastore", back: "Shared metadata repo for saved jobs; multiple/remote users share it via sqoop-site.xml or --meta-connect." },
    { front: "Staging table on export", back: "Gives all-or-nothing: load staging first, move to target only on full success. --clear-staging-table wipes it before rerun." },
    { front: "--update-key", back: "Updates already-exported rows: named cols form the WHERE of an UPDATE; add --update-mode allowinsert for upsert." },
    { front: "$CONDITIONS", back: "Mandatory token in a free-form --query; Sqoop replaces it per mapper. Escape as \\$CONDITIONS inside double quotes." },
    { front: "Password options", back: "-P (prompt), --password-file file:///... (automation), --password-alias + JCEKS (encrypted)." },
    { front: "Compression flags", back: "--compress / -z = gzip (.gz); --compression-codec BZip2Codec = .bz2. Not usable with --direct + binary formats." },
    { front: "--direct", back: "Uses native DB tools (mysqldump) for a faster path; only MySQL/PostgreSQL; doesn't support binary formats or BLOB/CLOB." },
    { front: "Default file format / default DB", back: "Default format = delimited text (--as-textfile). Other = SequenceFile. Default database vendor = MySQL." },
    { front: "Sqoop vs distcp", back: "Both are parallel map-only jobs, but distcp copies FILES between filesystems; Sqoop moves RECORDS between RDBMS and Hadoop." },
    { front: "HBase import gotcha", back: "Rows that are all-NULL are dropped — HBase can't store a row with no values, so you get fewer rows than expected." },
    { front: "Is Sqoop still supported?", back: "No — retired to the Apache Attic in 2021 (EOL). Use Spark JDBC, NiFi, or Debezium+Kafka Connect for new work." }
  ],
  quiz: [
    { q: "What direction is a Sqoop 'import'?", options: ["HDFS to RDBMS", "RDBMS to Hadoop", "Hive to HBase", "HDFS to local FS"], answer: 1, explain: "Import = RDBMS → Hadoop (HDFS/Hive/HBase). Export is the reverse." },
    { q: "How many mappers does Sqoop use by default?", options: ["1", "2", "4", "8"], answer: 2, explain: "Default is 4 mappers; change with -m / --num-mappers." },
    { q: "Which flag names the column used to parallelize the import?", options: ["--check-column", "--split-by", "--merge-key", "--boundary-query"], answer: 1, explain: "--split-by chooses the split column (defaults to the primary key)." },
    { q: "You have no primary key and a small table. Simplest safe import?", options: ["--direct", "-m 1", "--append", "--as-sequencefile"], answer: 1, explain: "-m 1 forces a single mapper, giving a serial import with no split column needed." },
    { q: "Which incremental mode captures UPDATES as well as inserts?", options: ["append", "lastmodified", "overwrite", "merge"], answer: 1, explain: "lastmodified uses a date column and catches inserts and updates; append catches only new inserts." },
    { q: "What does --warehouse-dir do differently from --target-dir?", options: ["Compresses output", "Creates a sub-dir named after the table under a parent", "Enables Hive import", "Sets the number of mappers"], answer: 1, explain: "warehouse-dir is a parent directory; Sqoop makes /parent/<table>. target-dir is the exact dir for one table." },
    { q: "What guarantees an all-or-nothing Sqoop EXPORT?", options: ["--append", "--validate", "--staging-table", "--direct"], answer: 2, explain: "A staging table loads first and moves to the target only on full success, avoiding partial exports." },
    { q: "Which token MUST appear in a free-form --query import?", options: ["$SPLIT", "$CONDITIONS", "$BOUNDARY", "$MAPPERS"], answer: 1, explain: "$CONDITIONS is replaced per mapper; escape it as \\$CONDITIONS inside double quotes." },
    { q: "A saved Sqoop job is most useful for incremental loads because it...", options: ["Runs faster", "Remembers the last-value automatically", "Skips the boundary query", "Compresses output"], answer: 1, explain: "The job persists incremental.last.value in the metastore, so each run continues from where the last stopped." },
    { q: "You requested 8 mappers but only 4 ran. Why?", options: ["No primary key", "The table is too small", "The cluster is capped at 4 parallel tasks", "Sqoop maxes out at 4"], answer: 2, explain: "Mappers can be ≤ the cluster's parallel-task slots; here that limit is 4." },
    { q: "Which password option keeps the password ENCRYPTED at rest?", options: ["-P", "--password", "--password-file", "--password-alias with JCEKS"], answer: 3, explain: "A Hadoop JCEKS credential store + --password-alias stores it encrypted; -P prompts, --password-file is plaintext." },
    { q: "You imported to HBase and got fewer rows than expected. Likely cause?", options: ["Wrong split-by", "Rows with all-NULL columns were dropped", "Compression removed rows", "Too few mappers"], answer: 1, explain: "HBase cannot store an all-NULL row, so such records are dropped during import." },
    { q: "Which is TRUE about Sqoop vs distcp?", options: ["Both move records between RDBMS and Hadoop", "distcp copies files; Sqoop moves records between RDBMS and Hadoop", "Sqoop copies files between clusters", "distcp needs a JDBC driver"], answer: 1, explain: "Both are parallel map-only jobs, but distcp copies files while Sqoop moves records to/from an RDBMS." },
    { q: "What does --merge-key do in a lastmodified import?", options: ["Merges output files", "Keeps only the latest version of each key", "Merges two tables", "Sets the primary key"], answer: 1, explain: "It dedups by key, keeping the newest row; it does not merge files (use hadoop fs -getmerge)." },
    { q: "For NEW pipelines in 2026, what should replace Sqoop?", options: ["Sqoop 2", "Spark JDBC / NiFi / Debezium+Kafka Connect", "MapReduce directly", "distcp"], answer: 1, explain: "Sqoop (1 and 2) is EOL; use Spark JDBC, NiFi, or Debezium+Kafka Connect / native cloud connectors." }
  ],
  qa: [
    { level: "basic", q: "What is Apache Sqoop?", a: "A command-line tool for bulk transfer of data between relational databases and the Hadoop ecosystem (HDFS/Hive/HBase). It generates a map-only MapReduce job under the hood." },
    { level: "basic", q: "What is the difference between import and export?", a: "Import pulls data FROM an RDBMS INTO Hadoop; export pushes data FROM HDFS back TO an RDBMS. The export target table must already exist." },
    { level: "basic", q: "What is the default file format and default database?", a: "Default file format is delimited text (--as-textfile); the other built-in is SequenceFile. The default database vendor context is MySQL." },
    { level: "basic", q: "How many mappers by default, and are there reducers?", a: "4 mappers by default (change with -m / --num-mappers). Sqoop jobs are map-only — no reducers. Output files are part-m-XXXXX." },
    { level: "basic", q: "Is a JDBC driver enough to connect Sqoop to a database?", a: "No. Sqoop needs both the JDBC driver AND a connector for the specific database." },
    { level: "basic", q: "Is Sqoop the same as distcp?", a: "No. Both are parallel map-only jobs, but distcp copies files between filesystems/clusters while Sqoop moves records between an RDBMS and Hadoop services." },
    { level: "intermediate", q: "Explain --split-by and why it matters.", a: "It names the column Sqoop uses to divide the table into ranges, one per mapper (defaults to the primary key). A numeric, indexed, evenly-distributed column gives balanced parallelism; a skewed column overloads one mapper." },
    { level: "intermediate", q: "How do you import a table that has no primary key?", a: "Use -m 1 (serial), or --split-by on a good numeric column, or --autoreset-to-one-mapper (forces one mapper only for PK-less tables during import-all-tables).", code: { lang: "bash", src: "sqoop import ... --table people -m 1 --target-dir /peopleresult" } },
    { level: "intermediate", q: "What is a boundary query and when do you override it?", a: "By default Sqoop runs SELECT MIN(col),MAX(col) to find split ranges. Override with --boundary-query when that query is slow or when you know the min/max, so the range is fixed before the job launches.", code: { lang: "bash", src: "sqoop import ... --boundary-query \"SELECT 1,68883\" --warehouse-dir /boundaryq" } },
    { level: "intermediate", q: "Append vs lastmodified incremental modes?", a: "append catches only new inserts using an increasing id + --last-value. lastmodified uses a date column and catches inserts AND updates; add --merge-key to dedup." },
    { level: "intermediate", q: "How does a saved Sqoop job help with incremental loads?", a: "It stores the config and auto-persists incremental.last.value in the metastore, so the next --exec continues exactly from the last run — no manual --last-value tracking." },
    { level: "intermediate", q: "How do you import the result of a free-form SQL query?", a: "Use --query with the mandatory $CONDITIONS token plus --target-dir and --split-by. Inside double quotes escape it as \\$CONDITIONS so the shell doesn't expand it.", code: { lang: "bash", src: "sqoop import ... --query 'select * from orders where $CONDITIONS AND order_id > 50000' --target-dir /data/orders3 --split-by order_id" } },
    { level: "intermediate", q: "How do you preserve NULLs when importing into Hive?", a: "Add --null-string '\\\\N' --null-non-string '\\\\N' on import (and --input-null-* on export), because Hive represents NULL as \\N, not the literal string null." },
    { level: "intermediate", q: "You asked for 8 mappers but only 4 ran — why?", a: "The MapReduce/YARN cluster is capped at 4 parallel task slots. The requested mapper count must be ≤ that limit." },
    { level: "advanced", q: "What is a staging table on export and what happens on failure?", a: "It guarantees all-or-nothing: data lands in a staging table (schema identical to target), then moves to the real table only on full success. Without staging, committed map tasks leave the target partially loaded; with staging the target is untouched. Use --clear-staging-table before reruns." },
    { level: "advanced", q: "How do you update rows already present in the export target?", a: "Use --update-key with a comma-separated list of columns; they form the WHERE of the generated UPDATE, other columns go in SET. Add --update-mode allowinsert for upsert (insert new + update existing).", code: { lang: "bash", src: "sqoop export ... --update-key card_id,transaction_dt --update-mode allowinsert --export-dir /data/card_trans.csv" } },
    { level: "advanced", q: "What does --merge-key do?", a: "In a lastmodified incremental import it merges old and new rows by key, keeping only the latest version (dedups keys). It does not merge files — use hadoop fs -getmerge for that." },
    { level: "advanced", q: "What is the Sqoop metastore?", a: "A shared metadata repository holding saved jobs. Locally it's $HOME/.sqoop/; a shared sqoop-metastore (via sqoop-site.xml or --meta-connect) lets multiple/remote users share and run saved jobs." },
    { level: "advanced", q: "Compare the three password options.", a: "-P prompts interactively (blocks automation); --password-file file:///... reads a file (enables fully automated jobs); --password-alias with a JCEKS credential store keeps the password encrypted at rest. Never hardcode --password in production." },
    { level: "advanced", q: "Why can't --direct be used with SequenceFiles or BLOB/CLOB?", a: "--direct uses native DB utilities like mysqldump that emit text, not binary Hadoop formats; and large-object (BLOB/CLOB) import requires the JDBC path, not the direct fast path." },
    { level: "advanced", q: "Sqoop 1 vs Sqoop 2 — and their status?", a: "Sqoop 1 is a thick CLI client with connectors on each client (what everyone used). Sqoop 2 added a server + REST/UI with centralized connectors/security but never reached feature parity and wasn't production-recommended. Both were retired to the Apache Attic in 2021." },
    { level: "scenario", q: "Import employees who joined after 2012-11-09.", a: "Use a --where filter on the date column.", code: { lang: "bash", src: "sqoop import --connect jdbc:mysql://host/dbname --table EMPLOYEES --where \"start_date > '2012-11-09'\"" } },
    { level: "scenario", q: "A table has valid outliers (ids 1–500 then 10000–10003). How do you import efficiently?", a: "Don't hide them in a boundary query (that filters them out). Run two imports — one for 1–500 and one for 10000–10003 — so each set is split evenly across mappers and the job stays fast." },
    { level: "scenario", q: "300 tables, import all except three — how?", a: "Use import-all-tables with --exclude-tables.", code: { lang: "bash", src: "sqoop import-all-tables --connect ... --exclude-tables Table298,Table123,Table299" } },
    { level: "scenario", q: "A big export failed mid-way. Was the target corrupted? How to rerun cleanly?", a: "Without staging the target may be partially loaded (each mapper commits its own transaction). Use --staging-table + --clear-staging-table so the target is only touched atomically and staging is wiped before each rerun." },
    { level: "scenario", q: "Source table updates constantly; keep HDFS in sync without duplicates.", a: "Use incremental lastmodified on the date column with --merge-key <pk>, ideally as a saved Sqoop job so last-value is remembered, scheduled by Airflow/Oozie.", code: { lang: "bash", src: "sqoop import ... --incremental lastmodified --check-column order_date --last-value '2022-09-22 03:20:09' --merge-key order_id" } },
    { level: "scenario", q: "How are Sqoop jobs scheduled in production?", a: "With Oozie (built-in Sqoop action) or Apache Airflow (e.g. BashOperator calling sqoop job --exec)." }
  ],
  scenarios: [
    {
      title: "Nightly RDBMS → Hive lake (Airflow-orchestrated)",
      problem: "A MySQL orders table grows daily; analysts need it in Hive with only new/changed rows loaded each night.",
      solution: "Create a saved Sqoop job in lastmodified incremental mode with --merge-key order_id and --hive-import. Schedule 'sqoop job --exec nightly_orders' from an Airflow BashOperator (or an Oozie Sqoop action). The metastore remembers last-value, so each run pulls only the delta and merges it, keeping Hive in sync. Downstream Spark/Hive SQL aggregates for reporting.",
      stack: ["Sqoop", "Hive", "Airflow", "HDFS"]
    },
    {
      title: "Curated aggregates → MySQL serving table (safe export)",
      problem: "A Spark job writes daily KPIs to HDFS; a dashboard reads them from MySQL. A failed load must never leave the serving table half-updated.",
      solution: "Spark writes delimited output to /kpis/date=.../. Sqoop export with --staging-table kpis_stage --clear-staging-table guarantees all-or-nothing; --update-key kpi_date + --update-mode allowinsert upserts today's row. Orchestrated by Airflow with a retry.",
      stack: ["Spark", "Sqoop", "MySQL", "Airflow"]
    },
    {
      title: "One-time bulk lift into HBase for random-access lookups",
      problem: "A customer profile table in Oracle must serve point lookups by customer_id at low latency.",
      solution: "Run sqoop import --hbase-table customers --column-family cf --hbase-row-key customer_id --hbase-create-table. Each source row becomes an HBase Put keyed by customer_id. Watch out: all-NULL rows are silently dropped, so verify counts. Hive external tables over the same HBase table give analysts SQL access.",
      stack: ["Sqoop", "HBase", "Hive", "Oracle"]
    },
    {
      title: "Modernization: replace a Sqoop pipeline with Spark JDBC / CDC",
      problem: "The Sqoop-based nightly import is EOL and the team has moved to a Spark/cloud platform.",
      solution: "Replace sqoop import with a Spark read.format('jdbc') job using partitionColumn/lowerBound/upperBound/numPartitions (the direct analog of --split-by + boundary query) writing Parquet to the lake. For near-real-time, swap nightly batch for Debezium + Kafka Connect CDC. Orchestrate with Airflow.",
      stack: ["Spark", "Debezium", "Kafka", "Airflow"]
    }
  ]
});
