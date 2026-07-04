window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "cloud",
    level: "beginner",
    title: "Partition an Athena table to cut scan cost",
    problem: "Analysts query a 2 TB <code>events</code> table in Athena, almost always filtering <code>WHERE event_date = '&lt;some day&gt;'</code>. Today the raw JSON sits in one flat prefix <code>s3://lake/raw/events/</code> and every query scans the full 2 TB — costing ~$10 each at $5/TB. How do you lay out the data so a single-day query scans megabytes, not terabytes?",
    solution: "Write the data as Hive-style partitioned Parquet: <code>s3://lake/curated/events/event_date=2025-07-04/…</code>, and register <code>event_date</code> as a partition column. Athena then <b>prunes</b> to just that day's prefix, scanning ~1/700th of the data. <ul><li><b>Partition on the low-cardinality filter column</b> (date) — not on something high-cardinality like <code>user_id</code>.</li><li>Convert JSON → <b>Parquet + Snappy</b> so only needed columns/bytes are read.</li><li>Use a one-time CTAS to backfill the partitioned table.</li></ul> Gotcha: partitioning only helps if queries actually filter on the partition key — otherwise Athena still scans everything.",
    stack: ["Athena", "S3", "Parquet"]
  },
  {
    topic: "cloud",
    level: "beginner",
    title: "Pick the engine: Glue vs EMR vs Lambda",
    problem: "You need to transform a single 20 MB CSV that lands in S3 a few times a day into cleaned Parquet. Reaching for a Spark cluster feels like overkill. Which compute — Lambda, Glue, or EMR — and why?",
    solution: "Use <b>Lambda</b>. The data is tiny, the trigger is event-driven, and the transform is simple — a Lambda invoked on <code>S3 ObjectCreated</code> processes it in seconds with zero standing cost and no cluster to warm up. <ul><li><b>Lambda</b>: small, fast, event-driven, &lt;15 min, low memory.</li><li><b>Glue</b>: serverless Spark for medium/large jobs, catalog integration, but ~1 min startup and DPU-hour cost.</li><li><b>EMR</b>: full Hadoop/Spark for very large or long-running batch, or when you need cluster-level control.</li></ul> Reaching for Glue/EMR here just adds startup latency and cost for a job that fits in Lambda's limits.",
    stack: ["Lambda", "S3", "Glue"]
  },
  {
    topic: "cloud",
    level: "beginner",
    title: "Least-privilege IAM role for a Glue job",
    problem: "A Glue job reads from <code>raw/</code> and writes to <code>curated/</code> in <code>s3://acme-lake</code>. A teammate wants to attach a policy with <code>s3:* on arn:aws:s3:::*</code> \"to be safe.\" Why is that wrong, and what policy do you attach instead?",
    solution: "Grant only the exact actions on the exact prefixes the job needs — <b>least privilege</b>. A wildcard <code>s3:*</code> on all buckets means a bug or compromise can read or delete every bucket in the account. <ul><li>Allow <code>s3:GetObject</code> on <code>arn:aws:s3:::acme-lake/raw/*</code>.</li><li>Allow <code>s3:PutObject</code> on <code>arn:aws:s3:::acme-lake/curated/*</code>.</li><li>Allow <code>s3:ListBucket</code> on the bucket ARN, scoped by prefix condition.</li></ul> Attach it as a <b>role</b> (not an access key) so the job gets temporary, auto-rotated STS credentials. No secrets are embedded, and the blast radius is a single bucket's two prefixes.",
    stack: ["IAM", "Glue", "S3"]
  },
  {
    topic: "cloud",
    level: "beginner",
    title: "Kinesis vs Firehose to land a stream in S3",
    problem: "A mobile app emits ~3k JSON events/sec. Product only wants them landed in S3 as Parquet, queryable in Athena within a couple minutes. No custom consumer logic, no replay needed. Kinesis Data Streams or Firehose?",
    solution: "Use <b>Kinesis Data Firehose</b>. It's fully managed: it buffers records, converts JSON→Parquet, partitions by <code>dt/hr</code>, and delivers to S3 with ~60s latency — <b>no consumer code</b>. <ul><li><b>Firehose</b>: managed land-to-S3, format conversion, buffering; <b>not replayable</b>, ~60s min latency.</li><li><b>Data Streams</b>: sub-second, ordered, replayable — but <i>you</i> write and operate consumers.</li></ul> Since the requirement is \"just get it into S3 as Parquet,\" Firehose is the least-code, least-ops choice. Reach for Data Streams only when you need low latency, ordering, or multiple replaying consumers.",
    stack: ["Firehose", "Kinesis", "S3", "Athena"]
  },
  {
    topic: "cloud",
    level: "beginner",
    title: "Lifecycle policy to tier cold raw data",
    problem: "Your <code>raw/</code> zone grows 500 GB/month and is queried heavily for the first month, occasionally for a quarter, then almost never — but compliance says keep it 1 year. It's all in S3 Standard and the bill keeps climbing. What do you configure?",
    solution: "Add an <b>S3 Lifecycle policy</b> on the <code>raw/</code> prefix that transitions objects by age and expires them at retention end: <ul><li>Day 30 → <b>Standard-IA</b> (cheaper, still ms access).</li><li>Day 90 → <b>Glacier Instant Retrieval</b> (archive priced, ms access).</li><li>Day 180 → <b>Deep Archive</b> (cheapest).</li><li>Day 365 → <b>Expiration</b> (auto-delete).</li></ul> This matches storage cost to access frequency with zero manual work. Gotcha: Glacier Flexible/Deep Archive have retrieval latency (mins–hours) and per-GB retrieval fees — only tier data there once truly cold, and keep anything still queried in Standard-IA or Glacier IR.",
    stack: ["S3 lifecycle", "S3"]
  },
  {
    topic: "cloud",
    level: "beginner",
    title: "Skip the crawler with partition projection",
    problem: "A Glue crawler runs on every load of a date-partitioned table to register new partitions. It's slow, costs money per run, and sometimes registers partitions minutes late so fresh data is missing from Athena. The schema never changes. What's the better approach?",
    solution: "Drop the crawler and use <b>Athena partition projection</b> (or explicit <code>ALTER TABLE ADD PARTITION</code>). With projection you declare the partition pattern (e.g. <code>dt</code> as a date range with <code>s3://lake/events/dt=${dt}/</code>) once in table properties, and Athena computes partition locations at query time — <b>no crawler, no metadata lag, no per-run cost</b>. <ul><li>Crawlers earn their keep on <b>unknown/evolving schemas</b>.</li><li>On a <b>stable, known schema</b>, projection is faster, deterministic, and free.</li></ul> Gotcha: projection requires the S3 layout to strictly match the declared pattern — irregular paths will silently miss data.",
    stack: ["Athena", "Glue", "S3"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "cloud",
    level: "intermediate",
    title: "Real-time clickstream lakehouse",
    problem: "Ingest 50k events/sec of clickstream, make it queryable in the lake within a minute, and serve <i>both</i> ad-hoc SQL and a BI dashboard — without running a 24/7 cluster. What architecture, and where does each tool earn its place?",
    solution: "App → <b>Kinesis Data Streams</b> (sharded, replayable) → <b>Firehose</b> buffers and converts JSON→Parquet, partitioned by <code>dt/hr</code>, into <code>s3://lake/raw/clicks/</code>. Partition projection registers partitions with no crawler lag. <b>Athena</b> serves analysts pay-per-scan, pruned by <code>dt</code>. A nightly <b>Glue Spark</b> job compacts/aggregates raw → gold <b>Iceberg</b> tables that <b>Redshift Spectrum</b> joins with warehouse dimensions for the executive dashboard. <b>Step Functions</b> orchestrates compaction; CloudWatch alarms on Firehose delivery failures. Data Streams (not Firehose alone) is the entry point because 50k/sec needs sharded throughput and replay for reprocessing.",
    stack: ["Kinesis", "Firehose", "S3", "Glue", "Athena", "Redshift Spectrum", "Iceberg", "Step Functions"]
  },
  {
    topic: "cloud",
    level: "intermediate",
    title: "Kinesis vs MSK for a multi-consumer backbone",
    problem: "Six teams want to independently consume a 200k-event/sec order stream — fraud, search indexing, analytics, and three microservices — each at its own pace, some replaying days of history. One team insists on Kafka Streams and exactly-once semantics. Kinesis Data Streams or MSK, and what's the deciding factor?",
    solution: "Choose <b>MSK</b> (managed Kafka). The deciders: <ul><li><b>Ecosystem</b>: Kafka Streams, Connect, and exactly-once are first-class on MSK, not on Kinesis.</li><li><b>Long retention & many replaying consumer groups</b>: Kafka's log + consumer-group model handles independent offsets and multi-day replay natively; Kinesis retention maxes at 365 days but with a shard/throughput and consumer model that's clunkier for this many independent readers.</li><li><b>Partition-level ordering</b> at high fan-out.</li></ul> Kinesis wins when you want <b>zero cluster ops</b> and AWS-native simplicity and don't need Kafka's tooling. Here, the Kafka-specific requirements (Streams + EOS + 6 replaying consumers) tip it to MSK despite the higher operational surface.",
    stack: ["MSK", "Kinesis", "Kafka Streams", "S3"]
  },
  {
    topic: "cloud",
    level: "intermediate",
    title: "Cost-optimized nightly batch (Spot + tiering)",
    problem: "A heavy nightly Spark aggregation over 5 TB is blowing the budget on an always-on EMR cluster that sits idle 22 hours a day. Cut the cost without hurting reliability.",
    solution: "Replace the persistent cluster with a <b>transient EMR cluster</b> launched by Step Functions/MWAA: <b>CORE nodes on-demand</b> for stability (HDFS/shuffle), <b>TASK nodes on Spot</b> (60–90% cheaper) for elastic parallelism, and <code>--auto-terminate</code> so you pay only for the ~40-minute run. Read/write <b>partitioned Parquet+Snappy</b> so Spark prunes input and shuffles less. Add an S3 <b>lifecycle</b> policy to tier raw data &gt;30 days to Standard-IA/Glacier IR. Net: idle cost → $0, compute ~70% lower, storage down too. Gotcha: don't put shuffle-heavy CORE/HDFS on Spot — a Spot reclaim mid-shuffle can fail the job; keep Spot on stateless TASK nodes.",
    stack: ["EMR (Spot)", "Step Functions", "S3 lifecycle", "Spark", "Parquet"]
  },
  {
    topic: "cloud",
    level: "intermediate",
    title: "Event-driven per-file processing with a DLQ",
    problem: "Partners drop files into S3 at random times; each must be validated, transformed, and cataloged immediately — polling is wasteful, and occasionally a malformed file must not silently vanish. Design it.",
    solution: "An <b>S3 ObjectCreated</b> event triggers a <b>Lambda</b> that validates the file and either processes small ones inline or calls <code>glue.start_job_run</code> for large ones. The Glue job writes normalized Parquet to <code>curated/</code> and does <code>ALTER TABLE ADD PARTITION</code> in the catalog. Failures route to an <b>SQS dead-letter queue</b> for retry/alerting — nothing vanishes silently. No cluster, no polling — pure pay-per-invocation. Wrap multi-file batches needing ordered steps in <b>Step Functions</b> for retries and error handling. Gotcha: S3 event notifications are at-least-once and can duplicate — make the Lambda/Glue step idempotent (e.g. key on object ETag).",
    stack: ["S3 events", "Lambda", "Glue", "SQS DLQ", "Step Functions"]
  },
  {
    topic: "cloud",
    level: "intermediate",
    title: "Step Functions vs Airflow for orchestration",
    problem: "Your pipeline is crawler → Glue Spark job → Athena CTAS → Redshift load, run nightly, with retries and Slack alerts on failure. The team already runs Airflow (MWAA) for a dozen other DAGs. Do you use Step Functions or MWAA here, and why?",
    solution: "Either works; the <b>deciding factor is the surrounding ecosystem and complexity</b>. <ul><li><b>MWAA (Airflow)</b> if you want one pane of glass with the team's existing DAGs, rich scheduling, backfills, cross-system operators, and Python-defined dependencies. It's a running service (fixed hourly cost) but centralizes everything.</li><li><b>Step Functions</b> if you want serverless, pay-per-transition, tight native <code>.sync</code> integration with Glue/Athena (it waits for job completion natively), and no cluster to run.</li></ul> Here, since MWAA is <b>already running</b> and the team knows it, adding one DAG avoids a second orchestration system and keeps alerting/backfills uniform. If this were a standalone, bursty, event-driven flow, Step Functions' serverless model would win.",
    stack: ["Step Functions", "Airflow", "Glue", "Athena", "Redshift"]
  },
  {
    topic: "cloud",
    level: "intermediate",
    title: "CDC from operational Postgres into the lakehouse",
    problem: "Keep an analytical copy of a transactional Postgres database fresh — inserts, updates, <i>and</i> deletes — without hammering the source or doing nightly full reloads.",
    solution: "<b>AWS DMS</b> with CDC reads the Postgres WAL and streams change records to <code>s3://lake/raw/cdc/orders/</code> as Parquet. A <b>Glue Spark</b> job runs an <b>Iceberg MERGE INTO</b> to upsert changes — applying updates and deletes — into <code>curated/orders</code>. Glue <b>bookmarks</b> ensure only new CDC files are processed. Athena/Redshift query the always-current table; Iceberg <b>time travel</b> reproduces prior snapshots for audits. <b>Lake Formation</b> restricts PII columns to authorized roles. Gotcha: order the MERGE by CDC sequence/LSN so out-of-order files don't apply a stale update after a newer one; dedupe on primary key + latest sequence within each batch.",
    stack: ["AWS DMS", "S3", "Glue Spark", "Apache Iceberg", "Lake Formation", "Athena"]
  },
  {
    topic: "cloud",
    level: "intermediate",
    title: "Athena vs Redshift for a BI workload",
    problem: "A dashboard team runs the same 30 dashboards refreshing every 5 minutes for 200 concurrent users, plus complex multi-table joins. A separate data-science team runs a handful of one-off exploratory queries a week. You have both on Athena today and Athena is throttling. What do you change?",
    solution: "Split by access pattern. <ul><li><b>Dashboards</b> → <b>Redshift</b>: provisioned MPP handles <b>high concurrency</b> and complex joins with sortkeys/distkeys, result caching, and materialized views — far better than Athena's per-query model, and predictable cost for a steady workload.</li><li><b>Ad-hoc data science</b> → keep on <b>Athena</b>: infrequent, pay-per-scan, zero standing cost.</li></ul> Use <b>Redshift Spectrum</b> so dashboards can still join hot warehouse tables with cold S3 data. Gotcha: Athena has per-account/workgroup concurrency limits — 200 users on 5-min refresh will hit them; Redshift with concurrency scaling is built for exactly this. Don't move the ad-hoc queries to Redshift — they'd waste provisioned capacity.",
    stack: ["Athena", "Redshift", "Redshift Spectrum", "S3"]
  },
  {
    topic: "cloud",
    level: "intermediate",
    title: "Federate S3 lakehouse with Snowflake",
    problem: "Finance standardized on Snowflake; your data platform is an S3 + Iceberg lakehouse populated by Glue. Finance needs the curated <code>orders</code> Iceberg table in Snowflake for their models, but you don't want to duplicate the data or run a nightly copy job. What do you do?",
    solution: "Use a <b>Snowflake Iceberg table with an external volume</b> pointing at the S3 location, using the Glue Data Catalog (or an Iceberg REST catalog) as the catalog source. Snowflake reads the <b>same Iceberg metadata/Parquet files</b> Glue writes — <b>no copy, single source of truth</b>. <ul><li>Glue/Spark owns writes (MERGE/compaction); Snowflake reads.</li><li>Iceberg's snapshot isolation means Snowflake sees consistent committed snapshots, never half-written files.</li></ul> Alternative if Snowflake must also write: pick one writer to avoid catalog conflicts, or use catalog-managed Iceberg so commits are coordinated. Gotcha: keep one engine as the authoritative writer — concurrent uncoordinated writers to the same Iceberg table risk commit conflicts and orphaned files.",
    stack: ["Snowflake", "Apache Iceberg", "S3", "Glue"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "cloud",
    level: "advanced",
    title: "Athena got slow and expensive — root-cause it",
    problem: "Six months in, Athena queries on <code>events</code> went from $0.05 to $8 each and take minutes. The table is partitioned by <code>dt</code> and written as Parquet. Query cost isn't dropping even when analysts filter one day. Walk from symptom to root cause.",
    solution: "Cost = bytes scanned, so trace <b>why one day still scans a lot</b>. Check in order: <ul><li><b>Small-files problem</b>: a streaming writer created millions of tiny Parquet files per partition. Engines spend time listing/opening, not reading; a single-day query touches 100k files. This is the usual culprit at the 6-month mark. Fix: compaction (rewrite to ~128 MB–1 GB files) or move to <b>Iceberg</b> with automatic compaction and manifest-based planning (no S3 listing).</li><li><b>Pruning actually working?</b> Is <code>dt</code> a real partition column, or a regular column being filtered post-scan? Check the <i>data scanned</i> stat.</li><li><b>Predicate on a non-partition column</b> forcing full column reads; add partition or bucketing.</li><li><code>SELECT *</code> defeating columnar pushdown.</li></ul> Verify each hypothesis against the query's <i>data scanned</i> metric before/after — don't guess.",
    stack: ["Athena", "S3", "Iceberg", "Parquet"]
  },
  {
    topic: "cloud",
    level: "advanced",
    title: "Kill the small-files problem from a stream",
    problem: "Firehose lands clickstream to S3, but to hit low latency you set a 60-second / 5 MB buffer, producing ~40k tiny files/day per partition. Athena and a downstream Spark job have both slowed to a crawl and S3 request costs are spiking. Fix it without losing near-real-time queryability.",
    solution: "Separate the <b>fast path</b> from the <b>efficient path</b>. <ul><li>Keep Firehose small-buffer for the <b>hot, recent</b> partition so analysts still see fresh data.</li><li>Run a <b>compaction</b> job (Glue/Spark or Iceberg <code>rewrite_data_files</code>) on partitions older than ~1 hour to coalesce into ~128 MB–1 GB Parquet files, then repoint the table.</li><li>Better: write into an <b>Iceberg</b> table and schedule Iceberg compaction + snapshot expiry — planning uses manifests, not S3 <code>LIST</code>, so query cost stops scaling with file count.</li></ul> Also raise the Firehose buffer where the SLA allows (e.g. 128 MB / 300s). Gotcha: after compaction, expire old Iceberg snapshots and clean orphan files or storage cost balloons from retained duplicates.",
    stack: ["Firehose", "S3", "Iceberg", "Glue Spark", "Athena"]
  },
  {
    topic: "cloud",
    level: "advanced",
    title: "Spot reclamation is failing the nightly job",
    problem: "Your transient EMR job runs TASK nodes on Spot to save money, but 2 nights out of 5 it fails near the end with lost-node/shuffle-fetch errors during a large join. Cost is great when it works; reliability isn't. Diagnose and fix without abandoning Spot.",
    solution: "Root cause: <b>Spot reclamation is taking nodes that hold shuffle/intermediate data</b>, and a big shuffle-heavy join can't refetch it. Fixes, layered: <ul><li>Keep <b>CORE nodes on-demand</b> and large enough; put <b>only stateless work on Spot TASK nodes</b> — never HDFS/shuffle-critical roles.</li><li>Enable <b>EMR managed scaling + instance fleets</b> with multiple instance types/AZs so a single-pool Spot shortage doesn't drain capacity.</li><li>Turn on <b>Spark external shuffle service / node decommissioning</b> so Spark drains a node gracefully on the 2-minute Spot interruption notice.</li><li>Checkpoint or persist the pre-join stage so a reclaim doesn't recompute from scratch.</li></ul> Gotcha: over-provisioning Spot in one instance type/AZ concentrates reclamation risk — diversify the fleet. If the join is the fragile part, run just that stage on on-demand and the rest on Spot.",
    stack: ["EMR (Spot)", "Spark", "Step Functions", "S3"]
  },
  {
    topic: "cloud",
    level: "advanced",
    title: "Column-level PII governance across every engine",
    problem: "Data scientists (Athena + EMR), a BI team (Redshift Spectrum), and Glue jobs all query the same <code>customers</code> table. Legal mandates: no one outside a small group may see <code>ssn</code> or <code>email</code>, and the control must hold no matter which engine is used. Bucket policies are becoming an unmanageable tangle. What's the design?",
    solution: "Move governance off S3 bucket policies and onto <b>Lake Formation</b>, which enforces catalog-level grants consistently across Athena, Redshift Spectrum, EMR, and Glue. <ul><li><b>Tag PII columns</b> with an LF-Tag (e.g. <code>classification=pii</code>) and grant column access by tag — new PII columns inherit the rule automatically.</li><li>Grant the general role <code>SELECT</code> on non-PII columns; grant the small group the full set. Use <b>data filters</b> for row-level or cell-level masking if needed.</li><li>Register the S3 location with Lake Formation and switch the catalog to LF permissions (remove the broad IAM/S3 grants that would otherwise bypass it).</li></ul> Gotcha: the classic hole is a leftover <b>IAM/S3 grant or an EMR role with direct S3 read</b> that reads the raw Parquet <i>around</i> Lake Formation — audit and remove those, or PII leaks despite the column grants.",
    stack: ["Lake Formation", "IAM", "Athena", "Redshift Spectrum", "EMR"]
  },
  {
    topic: "cloud",
    level: "advanced",
    title: "Iceberg CDC MERGE with out-of-order and late data",
    problem: "A DMS→S3→Iceberg CDC pipeline upserts orders via nightly Glue <code>MERGE INTO</code>. QA finds rows where an old value overwrote a newer one, and some deletes reappear. Volume is 500M rows with heavy update churn. What's going wrong and how do you make the MERGE correct and performant?",
    solution: "Two root causes: <b>out-of-order change application</b> and <b>duplicate change events</b>. Fixes: <ul><li><b>Dedupe within the batch by primary key, keeping the row with the max CDC sequence/LSN</b> (Postgres <code>lsn</code> / commit order) before merging — so the newest change wins, not the last-read file.</li><li>In <code>MERGE</code>, only update/delete <b>when the incoming sequence &gt; stored sequence</b>; store that sequence in the target so a re-delivered older event is ignored (idempotent).</li><li>Handle deletes explicitly: <code>WHEN MATCHED AND op='D' THEN DELETE</code>, and don't let a later re-insert of the same key resurrect it unless its sequence is newer.</li></ul> Performance at 500M rows: <b>partition/sort the Iceberg table</b> to match the merge key so it rewrites only affected files (copy-on-write), or use <b>merge-on-read</b> with delete files + scheduled compaction to avoid rewriting huge files each night. Gotcha: unbounded snapshot retention + copy-on-write MERGE explodes storage — expire snapshots and compact.",
    stack: ["Apache Iceberg", "AWS DMS", "Glue Spark", "S3", "Athena"]
  },
  {
    topic: "cloud",
    level: "advanced",
    title: "Cross-account, cross-region lakehouse for Snowflake + Redshift",
    problem: "A central data platform account owns the S3 + Iceberg lake in us-east-1. A finance BU runs Snowflake, and an analytics BU runs Redshift in a <i>different</i> account and us-west-2. Both need governed read access to the curated <code>orders</code> table, low query latency, and zero data duplication ideally. Design access and weigh the tradeoffs.",
    solution: "Central account is the single writer/owner; consumers get <b>governed cross-account reads</b>. <ul><li><b>Lake Formation cross-account sharing</b> grants the Redshift account column/row-scoped access to the catalog table; Redshift Spectrum reads it via an assumed role — governance travels with the grant.</li><li><b>Snowflake</b> reads the same Iceberg table via an external volume + catalog integration, using a storage integration role trusted cross-account.</li></ul> <b>The real tradeoff is cross-region</b>: querying us-east-1 S3 from us-west-2 adds latency and <b>cross-region data transfer cost</b> on every scan. Options: (a) accept it for low-volume finance queries, or (b) maintain a <b>us-west-2 replica</b> via S3 Cross-Region Replication (or an Iceberg replication job) — trading storage + eventual-consistency lag for lower query latency/egress. Gotcha: with a replica, keep <b>one writer</b> and replicate downstream; never let two regions write the same Iceberg table — commit conflicts and orphans. Least-privilege the cross-account trust roles to the exact prefixes/tables.",
    stack: ["Lake Formation", "Apache Iceberg", "S3", "Redshift Spectrum", "Snowflake", "IAM"]
  }
);
