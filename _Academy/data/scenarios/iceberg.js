window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "iceberg",
    level: "beginner",
    title: "Kill the accidental full-scan with hidden partitioning",
    problem: "Your Hive-style events table is partitioned by an explicit <code>event_day</code> string column derived from <code>ts</code>. Analysts keep writing <code>WHERE ts >= '2026-07-01'</code>, forget the <code>event_day</code> filter, and full-scan 40 TB — blowing up cost and cluster time. You're migrating to Iceberg. How do you make the pruning automatic?",
    solution: "Declare a <b>partition transform on the real column</b> rather than a physical derived column: <code>PARTITIONED BY (days(ts))</code>. Iceberg computes and stores the partition value from <code>ts</code> itself, so a filter on <code>ts</code> prunes partitions automatically — no <code>event_day</code> column to forget. <ul><li>Users never learn or reference the physical layout.</li><li>You can later change the transform (e.g. to <code>hours(ts)</code>) without touching a single query.</li></ul>Drop the derived column entirely; it was a footgun that leaked physical layout into every query.",
    stack: ["Apache Iceberg", "Spark SQL"]
  },
  {
    topic: "iceberg",
    level: "beginner",
    title: "Time-travel to reproduce yesterday's report",
    problem: "Finance says last night's revenue dashboard showed a different number than the same query run this morning, because a late backfill landed rows in between. They need to reproduce <i>exactly</i> what the table looked like at 06:00. The table is Iceberg. What do you do?",
    solution: "Use <b>time travel</b> — every write created an immutable snapshot, and old snapshots persist until expired. Query the table <code>TIMESTAMP AS OF '2026-07-03 06:00:00'</code> (or <code>VERSION AS OF &lt;snapshot-id&gt;</code> after inspecting <code>db.sales.snapshots</code>). This gives a reproducible read of the historical state with no backup restore and no separate audit copy. The only prerequisite: your <code>expire_snapshots</code> retention window must be long enough to still hold that snapshot.",
    stack: ["Apache Iceberg", "Trino"]
  },
  {
    topic: "iceberg",
    level: "beginner",
    title: "Add a nullable column to a 10 TB table without a rewrite",
    problem: "Product wants a new <code>region</code> column on a 10 TB orders table. In your old Parquet-by-position world this meant a full rewrite and a maintenance window. Business wants it now, with zero downtime and no reprocessing. How does Iceberg let you do this?",
    solution: "It's a pure <b>metadata operation</b>: <code>ALTER TABLE db.orders ADD COLUMN region string</code>. Iceberg tracks columns by a stable <b>field-id</b>, not name or position, so the add is instant — no data files are rewritten. Existing rows simply read <code>region</code> as <code>NULL</code>; new writes populate it. Because resolution is id-based, this can never shift or corrupt existing values the way a position-based format can when columns move.",
    stack: ["Apache Iceberg", "Spark SQL"]
  },
  {
    topic: "iceberg",
    level: "beginner",
    title: "Why Iceberg planning skips the S3 LIST tax",
    problem: "Your Hive table has 8 million small objects in S3. Query planning spends minutes issuing <code>LIST</code>/<code>HEAD</code> calls just to discover which files to read, and you're being throttled by S3. A colleague says moving to Iceberg fixes this 'for free'. Why?",
    solution: "Iceberg <b>never lists directories to find data</b>. The metadata tree — manifest list → manifest files — explicitly enumerates every data file with partition ranges and per-column min/max stats. Planning is a small metadata read (often a few KB) plus stats-based pruning, regardless of object count. <ul><li>No <code>LIST</code> storms, no S3 request throttling on plan.</li><li>Pruning happens at manifest and file level before a single data byte is read.</li></ul>The 8M-object problem becomes a metadata read, not a directory crawl.",
    stack: ["Apache Iceberg", "Trino", "S3"]
  },
  {
    topic: "iceberg",
    level: "beginner",
    title: "Choosing CoW vs MoR for a read-heavy dimension table",
    problem: "A <code>dim_customer</code> table is updated once a night in a small batch (a few thousand changed rows) but is read thousands of times a day by BI dashboards that must be snappy. Which write mode do you set, and why?",
    solution: "Use <b>Copy-on-Write (CoW)</b>. The update volume is tiny and infrequent, so rewriting the affected data files at write time is cheap, and in exchange every read is clean — no delete files to merge at query time. Set <code>write.update.mode='copy-on-write'</code> (and merge/delete modes to match). MoR would only add read-time merge overhead and a compaction dependency for no benefit here; MoR earns its keep on high-frequency streaming upserts, not a nightly batch of a few thousand rows.",
    stack: ["Apache Iceberg", "Spark SQL"]
  },
  {
    topic: "iceberg",
    level: "beginner",
    title: "Pick a catalog for a brand-new AWS lakehouse",
    problem: "You're standing up a fresh lakehouse on S3, all-in on AWS: EMR/Spark for ETL and Athena for ad-hoc SQL. Someone suggests the Hadoop catalog because it needs 'no extra service'. Is that safe? What should you use?",
    solution: "Avoid the <b>Hadoop catalog on S3</b> — it depends on atomic directory renames, which S3 does not provide, so concurrent commits can corrupt the table. For a native-AWS stack, use <b>AWS Glue Data Catalog</b>: serverless, no infra to run, and natively integrated with EMR and Athena. If you expect multi-engine/multi-cloud growth or want central access control, a <b>REST catalog</b> (Glue's REST endpoint, or Polaris/Lakekeeper) is the more future-proof choice. Hadoop catalog is fine only for local tests.",
    stack: ["Apache Iceberg", "AWS Glue", "EMR", "Athena", "S3"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "iceberg",
    level: "intermediate",
    title: "Real-time CDC lakehouse with Flink without wrecking reads",
    problem: "Operational Postgres changes must land in the analytics lake within seconds for near-real-time dashboards. A naive streaming write in copy-on-write mode either can't keep up or produces huge write amplification, while a naive MoR write buries Trino under millions of tiny files. Design the pipeline.",
    solution: "Capture CDC with <b>Debezium → Kafka</b>, and have <b>Flink upsert into Iceberg in merge-on-read</b> so writes are cheap small delete+data files — that's what streaming needs. Decouple ingestion from read performance: an <b>Airflow</b> DAG runs <code>rewrite_data_files</code> (bin-pack + sort on the primary key) and <code>rewrite_manifests</code> every ~15 min to compact files and apply deletes, plus nightly <code>expire_snapshots</code>. Trino serves dashboards on the compacted result. Freshness and interactive latency coexist precisely because writes are MoR and reads are kept fast by scheduled compaction.",
    stack: ["Apache Iceberg", "Debezium", "Kafka", "Flink", "Airflow", "Trino"]
  },
  {
    topic: "iceberg",
    level: "intermediate",
    title: "Evolve a coarse daily partition spec to hourly, live",
    problem: "A two-year-old events table was partitioned by <code>days(ts)</code>. Hourly volume has since exploded; a single day is now 1.5 TB and queries scanning 'today' read far too much. You cannot afford a multi-hour rewrite or any query downtime. How do you fix the layout?",
    solution: "Use <b>partition evolution</b>: <code>ALTER TABLE ... DROP PARTITION FIELD days(ts)</code> then <code>ADD PARTITION FIELD hours(ts)</code>. Existing daily files are untouched and keep their old spec; new writes are hourly. The planner records each file's spec-id and blends both specs transparently in one query — no rebuild, no reload, no query changes. Optionally run <code>rewrite_data_files</code> on just the hot recent partitions to physically re-cluster them to the new granularity. The old data doesn't need re-partitioning to stay correct — only re-partition it if the read benefit is worth the compute.",
    stack: ["Apache Iceberg", "Spark SQL", "Airflow"]
  },
  {
    topic: "iceberg",
    level: "intermediate",
    title: "One table, three engines: Spark + Trino + Snowflake",
    problem: "Your org runs Spark for ETL, Trino for BI, and Snowflake for finance — historically three copies of the data in three formats, triple storage, and endless reconciliation. Leadership wants one source of truth without giving up any of the three engines. How?",
    solution: "Land data <b>once</b> as Iceberg tables on S3 behind a <b>shared REST catalog</b> (Polaris/Unity/Lakekeeper). Spark owns ingestion, DML and maintenance (compaction, expiration). Trino queries the same tables for BI. Snowflake reads them as native/external Iceberg tables for finance. All three resolve the identical metadata tree and see consistent snapshots, so there are no copies, no divergent ETL, and no lock-in. The key discipline: <b>one writer owns maintenance</b> (Spark) so compaction/expiration don't race the readers, and everyone shares the same catalog endpoint.",
    stack: ["Apache Iceberg", "Spark", "Trino", "Snowflake", "REST Catalog (Polaris)", "S3"]
  },
  {
    topic: "iceberg",
    level: "intermediate",
    title: "Gate publication behind a data-quality check for instant rollback",
    problem: "A nightly Spark load occasionally emits corrupted rows; downstream dashboards break before anyone notices, and restoring from backup used to take hours. You want bad data to never reach consumers, and recovery to be instant if it does. Design it.",
    solution: "Exploit atomic snapshots. Run the load, then a <b>data-quality check</b> (row-count deltas, null/duplicate thresholds, referential checks) as an <b>Airflow</b> task <i>before</i> publishing. Because every load is a snapshot, if the check fails you <code>rollback_to_snapshot</code> to the last-good snapshot id — an atomic metadata pointer swap in milliseconds, no data movement. Keep a 7-day <code>expire_snapshots</code> window so recent good states are always available. The gate means a bad snapshot is never promoted to 'current'; the rollback is the safety net if a check is missed.",
    stack: ["Apache Iceberg", "Spark", "Airflow", "Data Quality checks"]
  },
  {
    topic: "iceberg",
    level: "intermediate",
    title: "REST vs Glue vs Nessie for a growing platform",
    problem: "You're on AWS today (Glue catalog) but the roadmap adds a second cloud, a data-versioning requirement (isolated 'staging' data that can be validated then merged to prod), and multi-engine access with centralized RBAC. Which catalog do you standardize on and why?",
    solution: "Weigh the three: <ul><li><b>Glue</b> — great serverless fit while purely on AWS, but AWS-specific and no branching.</li><li><b>Nessie</b> — Git-like <b>branches/tags/merges</b> directly answer the 'validate on a branch, merge to prod' requirement; ideal for multi-environment data workflows.</li><li><b>REST catalog</b> (Polaris/Unity/Lakekeeper) — the open, engine- and cloud-agnostic standard with central RBAC; Polaris even adds catalog-level access control.</li></ul>Given multi-cloud + multi-engine + central RBAC, standardize on a <b>REST catalog</b>; if the branching workflow is central, Nessie (which also speaks REST) is the sharper pick. Avoid pinning the platform's future to Glue's AWS boundary.",
    stack: ["Apache Iceberg", "AWS Glue", "Nessie", "REST Catalog (Polaris)"]
  },
  {
    topic: "iceberg",
    level: "intermediate",
    title: "Bucketing to tame a high-cardinality join key",
    problem: "A 5 TB clickstream table is partitioned only by <code>days(ts)</code>. Joins and dedup on <code>user_id</code> (hundreds of millions of distinct values) shuffle enormously, and per-day partitions each hold thousands of tiny files after streaming ingestion. How do you improve join/dedup cost and file counts?",
    solution: "Add a <b>bucket transform</b> on the join key alongside the time partition: <code>PARTITIONED BY (days(ts), bucket(64, user_id))</code>. Bucketing hashes <code>user_id</code> into a fixed number of buckets, so: <ul><li>File count per partition is bounded and predictable (no more small-file explosion per user).</li><li>Joins/dedup on <code>user_id</code> can be co-located by bucket, cutting shuffle.</li></ul>You can add this via <b>partition evolution</b> without rewriting history, then <code>rewrite_data_files</code> the recent hot partitions into the new bucketed layout. Pick the bucket count from cardinality and target file size — too few gives huge files, too many gives tiny ones.",
    stack: ["Apache Iceberg", "Spark", "Trino"]
  },
  {
    topic: "iceberg",
    level: "intermediate",
    title: "GDPR right-to-erasure on a read-heavy table",
    problem: "Legal requires deleting all rows for specific users within the SLA, on a 20 TB table that is read constantly by BI and is currently CoW. Point deletes are scattered across thousands of files, so a CoW delete would rewrite an enormous amount of data. How do you satisfy erasure without a massive rewrite storm — while keeping reads correct?",
    solution: "Do the erasure as a <b>merge-on-read delete</b> (temporarily set <code>write.delete.mode='merge-on-read'</code>): Iceberg writes small <b>equality delete files</b> on <code>user_id</code>, so the rows are immediately invisible to all readers via read-time merge — no giant CoW rewrite at deletion time. Then schedule <code>rewrite_data_files</code> to physically purge the deleted rows and drop the delete files, and <code>expire_snapshots</code> to remove older snapshots that still contain the data (compliance requires the data actually leave storage, not just be hidden). The gotcha: erasure isn't complete until compaction + snapshot expiry have removed the underlying rows and their history.",
    stack: ["Apache Iceberg", "Spark SQL", "Airflow"]
  },
  {
    topic: "iceberg",
    level: "intermediate",
    title: "Backfill two years of history without blocking live writes",
    problem: "You must backfill 2 years of reprocessed history into a table that Flink is actively streaming into. A single giant Spark overwrite would conflict with the streaming commits and risk clobbering fresh data. How do you land the backfill safely and cheaply?",
    solution: "Write the backfill as <b>appends into distinct partitions</b> (the historical date ranges), never as a full-table overwrite. Iceberg's optimistic concurrency means appends to <i>different</i> partitions than the streaming writer don't logically conflict — the CAS retries cleanly. Use per-partition <code>replacePartitions</code>/dynamic overwrite scoped to only the backfilled dates so live partitions are untouched. Commit in reasonable batches (not millions of tiny commits) to limit metadata churn, and run <code>rewrite_manifests</code> afterward. The rule: partition-scoped writes + append semantics let batch backfill and streaming coexist without contention.",
    stack: ["Apache Iceberg", "Spark", "Flink", "Airflow"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "iceberg",
    level: "advanced",
    title: "Debug: Trino reads on a Flink CDC table got 10x slower",
    problem: "A Flink-fed MoR table served Trino fine for weeks; now the same dashboards are 10x slower and query planning alone takes 30+ seconds. Ingestion volume is unchanged. Walk from symptom to root cause to fix.",
    solution: "Symptom → cause: MoR streaming steadily accumulates <b>small data files, positional/equality delete files, and manifests</b>. Reads now (a) open thousands of tiny files, (b) merge a growing pile of delete files at read time, and (c) planning scans bloated manifest metadata — hence slow planning <i>and</i> slow reads. Diagnose via the <code>files</code>, <code>manifests</code>, and <code>metadata_log_entries</code> metadata tables (count files/deletes per partition). Fix: schedule <code>rewrite_data_files</code> (bin-pack + sort on the query key, which also applies/removes deletes), <code>rewrite_manifests</code>, and <code>expire_snapshots</code>. Root fix: maintenance cadence must scale with ingestion rate — the pipeline was never broken, its compaction just wasn't keeping pace with commit frequency.",
    stack: ["Apache Iceberg", "Flink", "Trino", "Spark", "Airflow"]
  },
  {
    topic: "iceberg",
    level: "advanced",
    title: "Two engines fighting: commit conflicts and lost throughput",
    problem: "Spark ETL and Flink streaming both write to the same table, and you're seeing frequent commit failures/retries that stall the ETL job and occasionally a maintenance job wipes files a concurrent writer still needed. Why is this happening, and how do you make concurrent writes reliable?",
    solution: "Iceberg uses <b>optimistic concurrency</b>: each writer CAS-swaps the metadata pointer; the loser re-reads the latest snapshot and retries. Conflicts spike when writers <b>target overlapping partitions</b> or commit too frequently, and unbounded retries stall throughput. Fixes: <ul><li><b>Partition-isolate writers</b> so appends touch disjoint partitions (no logical conflict → clean retry).</li><li>Prefer <b>fewer, larger commits</b> to cut CAS contention.</li><li>Run maintenance (<code>expire_snapshots</code>, <code>remove_orphan_files</code>) with a conservative <b>older-than</b> window so it never touches files an in-flight writer references.</li></ul>The orphan-cleanup incident is the tell: an aggressive age threshold deleted files from a still-committing job — always give maintenance a safety margin larger than your longest write.",
    stack: ["Apache Iceberg", "Spark", "Flink", "Airflow"]
  },
  {
    topic: "iceberg",
    level: "advanced",
    title: "Design snapshot expiry + orphan cleanup that never eats live data",
    problem: "Storage cost is climbing because snapshots and orphan files accumulate, but a previous cleanup attempt deleted files an in-flight job needed and corrupted a table. Design a maintenance regime that bounds cost yet is provably safe on S3 with concurrent writers.",
    solution: "Separate the concerns and order them: <ul><li><b>expire_snapshots</b> with a retention that matches your rollback/audit SLA (e.g. 7 days) — this also deletes data files no surviving snapshot references.</li><li><b>remove_orphan_files</b> with an <code>older_than</code> window <b>larger than your longest possible write</b> (e.g. 3 days) so in-flight files are never candidates; run it <i>after</i> expiration.</li></ul>Hard rules: never point orphan removal at a location shared by multiple tables (it can't tell whose files they are); make each task idempotent with alerting; and on eventually-consistent stores account for listing lag. The corruption came from too-aggressive an age threshold — safety comes from the age margin, not from being clever.",
    stack: ["Apache Iceberg", "Spark", "Airflow", "S3"]
  },
  {
    topic: "iceberg",
    level: "advanced",
    title: "CoW vs MoR under a mixed streaming-upsert + BI workload",
    problem: "One table must absorb continuous CDC upserts (thousands/sec) AND serve latency-sensitive executive BI. Pure CoW makes the write path fall over (rewriting files per micro-batch); pure MoR makes BI reads slow from delete-file merges. There's no single global setting that wins. What do you do?",
    solution: "Recognize this is a <b>write-vs-read latency tradeoff with no free lunch</b>, and engineer around it rather than pick one mode blindly: <ul><li>Use <b>MoR for the ingest path</b> (cheap writes keep up with the stream).</li><li>Make reads fast via <b>aggressive, frequent compaction</b> — <code>rewrite_data_files</code> with sort/z-order on BI filter keys, tuned <code>target-file-size-bytes</code>, and periodic delete-file compaction — so the delete backlog readers merge stays small.</li><li>If BI truly needs pristine reads, serve it from a <b>compacted downstream table or CoW mirror</b> refreshed on a cadence, isolating hot ingestion from cold reads.</li></ul>The decision isn't CoW-or-MoR; it's <i>where you spend the compaction budget</i> to convert cheap writes into fast reads, and whether to physically separate the two workloads.",
    stack: ["Apache Iceberg", "Flink", "Spark", "Trino"]
  },
  {
    topic: "iceberg",
    level: "advanced",
    title: "Multi-engine writes with catalogs that don't agree",
    problem: "Spark uses a REST catalog, but a legacy Athena/Glue pipeline writes the 'same' table through the Glue catalog, and Snowflake reads it as an external Iceberg table pointed at a stale metadata location. Occasionally engines see different current snapshots or a writer overwrites another's commit. What's the root problem and the fix?",
    solution: "The invariant Iceberg relies on is <b>one authoritative catalog holding the single current-metadata pointer with atomic CAS</b>. Here two catalogs (REST and Glue) each think they own the pointer, so commits aren't serialized against a common source of truth — that's the split-brain causing divergent snapshots and clobbered commits; Snowflake's stale external pointer is a third symptom. Fix: choose <b>one catalog of record</b> (ideally a REST catalog) and route <i>all</i> writers through it; have Snowflake read via that catalog (catalog-integrated Iceberg), not a hand-pinned metadata path. If Glue must remain, use catalog federation/sync so there is still exactly one committer of record. Never let two catalogs independently mutate the same table.",
    stack: ["Apache Iceberg", "Spark", "Athena", "AWS Glue", "Snowflake", "REST Catalog"]
  },
  {
    topic: "iceberg",
    level: "advanced",
    title: "Selective queries scan too much despite partitioning",
    problem: "An analyst filters a 30 TB Iceberg table on <code>customer_id</code> and <code>status</code> (not the partition columns). Even with correct <code>days(ts)</code> partitioning, queries read far more data than the result warrants and are slow and expensive. Partition pruning is working — so why the over-read, and how do you fix it?",
    solution: "Partition pruning only narrows to date; within a partition, files are pruned by <b>column min/max stats</b>, and if the data isn't <b>clustered</b> on <code>customer_id</code>/<code>status</code> those stats overlap across every file — so min/max can't exclude anything and you read the whole partition. Fix by <b>data clustering</b>: <code>rewrite_data_files</code> with a <b>sort or z-order</b> on the common filter columns so each file holds a tight, non-overlapping range and file-level pruning becomes effective. Also right-size files (<code>write.target-file-size-bytes</code> ~128MB–1GB) and, for a very high-cardinality equality key, consider <code>bucket()</code> so lookups hit a bounded set of files. The lesson: partitioning bounds <i>where</i>, but sort/z-order clustering is what makes <i>within-partition</i> stats prune — layout, not just partition spec, drives selective-query performance.",
    stack: ["Apache Iceberg", "Spark", "Trino"]
  }
);
