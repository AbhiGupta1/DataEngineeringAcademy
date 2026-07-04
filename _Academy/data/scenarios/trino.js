window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ─────────────────────────── BEGINNER (6) ───────────────────────────
  {
    topic: "trino",
    level: "beginner",
    title: "One query across S3 and Postgres",
    problem: "Leadership wants a revenue-by-region report joining last year's orders (Iceberg Parquet on S3, ~2B rows) to the live customer table (PostgreSQL, ~5M rows). No ETL pipeline exists yet and they want the number this afternoon. What do you do and why?",
    solution: "Configure two Trino catalogs — <code>iceberg</code> (Glue/HMS + S3) and <code>postgres</code> (JDBC) — and write a single federated <code>SELECT</code> joining <code>iceberg.sales.orders</code> to <code>postgres.crm.customers</code>. Trino reads each source in place and joins in memory; no ingestion job is needed. <b>Why Trino:</b> it is pure compute with no storage of its own, so cross-source joins are its core competency. <b>Gotcha:</b> put a <code>WHERE order_date >= …</code> on the fact table so predicate pushdown prunes S3 files, and let the tiny customer dimension be broadcast rather than pulling all 2B order rows over the wire.",
    stack: ["Trino", "Iceberg", "S3", "PostgreSQL"]
  },
  {
    topic: "trino",
    level: "beginner",
    title: "Why did my query die with EXCEEDED_LOCAL_MEMORY_LIMIT?",
    problem: "An analyst runs a big <code>GROUP BY</code> with a high-cardinality key and a join, and it fails with <code>EXCEEDED_LOCAL_MEMORY_LIMIT</code> after two minutes. Smaller versions of the query work fine. What is happening and what is the first lever to pull?",
    solution: "The join/aggregation hash tables for that query exceeded <code>query.max-memory-per-node</code> on some worker. Trino streams in memory and, by default, has nowhere to put oversized operator state, so it kills the query rather than silently thrashing. <b>First lever:</b> enable <b>spill-to-disk</b> (<code>spill-enabled=true</code> + <code>spiller-spill-path</code>) so hash joins/aggregations spill state to local disk and finish, trading speed for completion. <b>Also check:</b> whether the query really needs that grouping granularity, and whether stats are missing (a bad join order can inflate intermediate rows). Spilling is the fix that lets it complete <i>today</i>; better stats and a smaller result are the real cure.",
    stack: ["Trino"]
  },
  {
    topic: "trino",
    level: "beginner",
    title: "Pushdown: filter at the source, not in Trino",
    problem: "A dashboard query filters a 200-column, 500M-row PostgreSQL table down to one customer's last 30 days, but it takes 40 seconds even though the result is 3,000 rows. <code>EXPLAIN</code> shows a full table scan pulled into Trino. Why, and how do you fix it?",
    solution: "Trino is dragging the whole table across JDBC and filtering locally because the predicate isn't being <b>pushed down</b> — often due to a non-sargable expression (e.g. wrapping the column in a function) or an unsupported operator. <b>Fix:</b> rewrite the filter so it pushes down (compare the raw column to a literal/range), and select only the columns you need so <b>projection pushdown</b> avoids reading all 200. With predicate + projection pushdown, PostgreSQL returns ~3,000 narrow rows instead of 500M wide ones. <b>Rule of thumb:</b> pushdown is usually the single biggest performance lever for JDBC and columnar connectors — always confirm it in <code>EXPLAIN</code>.",
    stack: ["Trino", "PostgreSQL"]
  },
  {
    topic: "trino",
    level: "beginner",
    title: "Should this batch job run on Trino or Spark?",
    problem: "A team wants to run a 3-hour nightly transformation that reads 10 TB, does several wide shuffles, and writes a compacted Iceberg table. They already have a Trino cluster and ask if they should just use it. What do you advise?",
    solution: "Use <b>Spark</b> for this, not (default) Trino. Trino's in-memory pipelined execution has <b>no fault tolerance by default</b> — one worker dying during hour three kills the whole 3-hour query with no checkpoint to resume from. Spark's DAG with disk spill and stage retries is built exactly for long, fault-sensitive batch. <b>Nuance:</b> Trino <i>can</i> do batch via Fault-Tolerant Execution (<code>retry-policy=TASK</code> + a spooling exchange manager), but that adds I/O and is best on a dedicated batch cluster. Keep Trino for what it's great at — interactive reads on the resulting Iceberg table.",
    stack: ["Trino", "Spark", "Iceberg"]
  },
  {
    topic: "trino",
    level: "beginner",
    title: "The Hive Metastore outlives Hive",
    problem: "A team is retiring Hive-on-Tez but their old Trino and new Spark jobs both need to see the same tables on S3. Someone suggests deleting the Hive Metastore since 'we don't use Hive anymore.' Is that safe?",
    solution: "No — keep the metastore. The <b>Hive Metastore (HMS)</b> is the shared <i>catalog</i> that maps table names → schemas → file locations on object storage; Trino, Spark, and Flink all read it to know what tables exist and where the data lives. Retiring Hive-the-<i>engine</i> is unrelated to retiring the <i>metadata service</i>. <b>Why it matters:</b> delete HMS and every engine loses its map of the lakehouse. If you want to modernize, migrate the catalog to AWS Glue, Nessie, or Unity Catalog (or Iceberg's REST catalog) — a swap of the metadata layer, not a deletion.",
    stack: ["Trino", "Hive Metastore", "Spark", "S3"]
  },
  {
    topic: "trino",
    level: "beginner",
    title: "When NOT to reach for Trino",
    problem: "A product team asks Trino to back a user-facing feature: look up a single order by ID and update its status, thousands of times per second, with sub-10ms latency. Can Trino do it?",
    solution: "No — this is the wrong tool. Trino is a <b>distributed analytical (OLAP) query engine</b>, not an OLTP database: it has no indexes on primary keys for point lookups, no row-level updates as a system of record, and per-query coordination overhead that makes sub-10ms single-row work impossible at high QPS. <b>Use instead:</b> PostgreSQL, MySQL, or a key-value store for the transactional path. <b>The line to remember:</b> Trino is for scanning and aggregating lots of data interactively and federating across sources — not point reads, single-row writes, or being a system of record. You could later query those tables analytically <i>through</i> Trino via its JDBC connector.",
    stack: ["Trino", "PostgreSQL"]
  },

  // ───────────────────────── INTERMEDIATE (8) ─────────────────────────
  {
    topic: "trino",
    level: "intermediate",
    title: "Lakehouse serving layer: Spark writes, Trino reads",
    problem: "A retailer lands raw JSON events in S3 and needs both heavy nightly transforms and second-latency BI dashboards on the results — on the same data, with no copies. How do you architect the read/write split?",
    solution: "Split the engines by workload over one storage layer. <b>Airflow</b> schedules a nightly <b>Spark</b> job that parses raw JSON, transforms, and writes/compacts <b>Iceberg</b> tables on <b>S3</b>, registered in <b>AWS Glue</b>. <b>Trino</b> points at the same Glue catalog and Iceberg tables; Superset/Tableau connect via JDBC for interactive dashboards. <b>Why this split:</b> Spark owns the fault-tolerant write/compaction path; Trino owns the low-latency MPP read path — one storage, two engines, zero data movement. <b>Gotcha:</b> schedule Iceberg <code>OPTIMIZE</code>/compaction in the Spark job so Trino isn't scanning thousands of small files; run <code>ANALYZE</code> so Trino's CBO has stats.",
    stack: ["Spark", "Iceberg", "S3", "AWS Glue", "Airflow", "Trino", "Superset"]
  },
  {
    topic: "trino",
    level: "intermediate",
    title: "Federated 360° customer view before any ETL",
    problem: "Sales sits in Salesforce-exported Parquet on S3, live orders in PostgreSQL, and clickstream in Kafka. Leadership wants a unified per-customer view <i>today</i>. Building three ingestion pipelines would take weeks. What's the fastest defensible path?",
    solution: "Configure three Trino catalogs (<code>iceberg</code>/<code>hive</code> for S3, <code>postgresql</code>, <code>kafka</code>) and write one federated SQL that joins the S3 sales fact to the Postgres customer dimension and enriches with recent Kafka events — no ingestion job at all. <b>Why federation first:</b> it delivers value in hours instead of weeks and validates the join logic against real data before you invest in pipelines. <b>Tradeoff & gotcha:</b> the Kafka connector reads a bounded window of the topic (not the full history), and every run re-reads the sources live, so this won't scale to a heavily-used dashboard. Once the report proves valuable, materialize the hot parts into Iceberg for speed. Federation is the prototype; the pipeline is the product.",
    stack: ["Trino", "Iceberg", "S3", "PostgreSQL", "Kafka"]
  },
  {
    topic: "trino",
    level: "intermediate",
    title: "Migrating off slow Hive-on-Tez dashboards",
    problem: "Legacy Hive-on-Tez dashboards take 10+ minutes and analysts are revolting. A full re-platform isn't approved. How do you cut latency to seconds without rewriting every pipeline?",
    solution: "Keep the <b>Hive Metastore</b> as the catalog but point <b>Trino</b> at the same S3/HDFS tables — no data migration required. Convert the hot query-driving tables from raw/text to <b>Iceberg/Parquet</b>, run <code>ANALYZE</code> so the CBO has stats, and confirm <b>dynamic filtering</b> fires on the fact-dimension joins. Interactive queries drop from minutes to seconds because Trino pipelines in memory instead of spinning up MapReduce/Tez stages per step. <b>What stays on Hive/Spark:</b> the heavy nightly rollups — only the <i>interactive read layer</i> moves to Trino. <b>Gotcha:</b> without <code>ANALYZE</code>, Trino inherits Hive's lack of stats and may pick a bad join order.",
    stack: ["Trino", "Hive Metastore", "HDFS", "S3", "Iceberg", "Spark"]
  },
  {
    topic: "trino",
    level: "intermediate",
    title: "Data mesh: one SQL front door over many stores",
    problem: "Three domain teams own their own stores — one on Snowflake, one on BigQuery, one on Iceberg/S3. A central analytics team needs cross-domain reports but the domains refuse to centralize their data. How do you serve them?",
    solution: "Stand up a shared <b>Trino</b> cluster with per-domain connectors (<code>snowflake</code>, <code>bigquery</code>, <code>iceberg</code>) so every domain's data product appears as <code>catalog.schema.table</code>. Cross-domain SQL federates on demand; each team keeps ownership and storage — the <b>data-mesh</b> principle with Trino as the single SQL front door. <b>Govern it</b> with resource groups (so one team can't starve the cluster) and access control per catalog. <b>Key tradeoff:</b> Trino queries Snowflake/BigQuery <i>live</i>, so federated joins pull data across clouds and incur egress + warehouse compute cost — push down filters aggressively and cache/materialize the hottest cross-domain results in Iceberg to control cost.",
    stack: ["Trino", "Snowflake", "BigQuery", "Iceberg", "S3"]
  },
  {
    topic: "trino",
    level: "intermediate",
    title: "Broadcast or partitioned join — and who decides?",
    problem: "A star-schema query joins a 3B-row fact table to a 40K-row date dimension and a 900M-row product dimension. One team hard-codes a broadcast hint everywhere 'because broadcast is faster.' Is that right?",
    solution: "No — the right distribution depends on the size of each side, and the CBO should decide, not a blanket hint. <b>Broadcast</b> the tiny 40K-row date dimension to every worker (avoids shuffling the 3B-row fact) — cheap and correct. But broadcasting the 900M-row product dimension would replicate ~900M rows to every worker and blow up memory; that join should be <b>partitioned</b> (hash-shuffle both sides by the join key). <b>Do this:</b> set <code>join_distribution_type=AUTOMATIC</code> and ensure stats exist via <code>ANALYZE</code>/Iceberg metadata so the optimizer picks broadcast vs partitioned per join. <b>Gotcha:</b> a blanket broadcast hint on a large build side is a classic cause of <code>EXCEEDED_LOCAL_MEMORY_LIMIT</code>.",
    stack: ["Trino", "Iceberg", "S3"]
  },
  {
    topic: "trino",
    level: "intermediate",
    title: "Dynamic filtering on a huge fact scan",
    problem: "A query filters orders to a handful of stores via <code>JOIN stores WHERE region='EU'</code>, but <code>EXPLAIN ANALYZE</code> shows Trino scanning all 5B order rows and 20,000 Parquet files even though only ~3% match. The partition key is <code>store_id</code>. How do you make it read only what it needs?",
    solution: "Ensure <b>dynamic filtering</b> is working. At runtime Trino builds a filter from the small <b>build</b> side (the matching <code>store_id</code>s from the region='EU' stores) and pushes it into the large <b>probe</b>-side scan, so Parquet files/partitions that can't match are skipped <i>before</i> reading. <b>Why it wasn't firing:</b> commonly the build side is too large to collect, stats are missing so the optimizer chose a plan without it, or the fact table isn't partitioned/clustered on <code>store_id</code> so there's nothing to prune. <b>Fix:</b> partition or sort the fact by <code>store_id</code>, run <code>ANALYZE</code>, keep the dimension small, and verify in <code>EXPLAIN ANALYZE</code> that the dynamic filter appears and cuts the scanned split count.",
    stack: ["Trino", "Iceberg", "S3"]
  },
  {
    topic: "trino",
    level: "intermediate",
    title: "Analysts vs dashboards on one cluster",
    problem: "Ad-hoc analysts routinely fire enormous cross-join exploratory queries on the shared cluster, and the executive BI dashboards stall or time out whenever they do. Adding more hardware only delays the next collision. What's the durable fix?",
    solution: "Introduce <b>resource groups</b> to partition cluster capacity and queue by workload. Create a high-priority group with <i>guaranteed</i> CPU/memory and high scheduling weight for the BI dashboards, and a separate lower-weight group for ad-hoc analysts with a memory cap, a max-concurrency limit, and queuing when they exceed it. <b>Why this over more hardware:</b> the problem is contention and isolation, not raw capacity — resource groups guarantee the dashboards a slice no runaway query can take. <b>Go further:</b> route genuinely long/heavy analyst jobs to a separate batch cluster (optionally FTE-enabled) so the interactive cluster stays snappy.",
    stack: ["Trino", "Superset"]
  },
  {
    topic: "trino",
    level: "intermediate",
    title: "Kafka as a Trino catalog — how far does it go?",
    problem: "A team wants to join the last hour of a Kafka orders topic to a Postgres customer table in Trino, and also asks whether they can point Superset at Trino to build a live streaming dashboard that refreshes every 5 seconds. What works and what doesn't?",
    solution: "The <b>join works</b>: the Trino Kafka connector exposes a topic as a table (keys/values decoded via a schema), so you can federate <code>kafka.events.orders</code> against <code>postgres.crm.customers</code> for ad-hoc enrichment. But a <b>5-second live dashboard does not</b>: each query re-scans Kafka partition offsets from scratch — there's no incremental/continuous execution and no server-side windowing, so it's expensive and re-reads a bounded offset range, not a true stream. <b>Right tool for streaming:</b> use Flink or Kafka Streams to compute the aggregation continuously and sink to Iceberg/Postgres, then let Trino serve reads. <b>Use Trino's Kafka connector for:</b> ad-hoc inspection and occasional enrichment joins, not as a streaming engine.",
    stack: ["Trino", "Kafka", "PostgreSQL", "Flink"]
  },

  // ─────────────────────────── ADVANCED (6) ───────────────────────────
  {
    topic: "trino",
    level: "advanced",
    title: "Diagnosing a slow S3-fact ⋈ Postgres-dimension dashboard",
    problem: "A dashboard joining an Iceberg fact table on S3 to a PostgreSQL dimension went from 4s to 90s over a month with no query change. Data volume grew ~15%. You have one shot with <code>EXPLAIN ANALYZE</code>. Walk the diagnosis from symptom to root cause.",
    solution: "Read <code>EXPLAIN ANALYZE</code> stage-by-stage and check, in order: <ul><li><b>Pushdown to Postgres</b> — is the WHERE reaching the DB, or is the whole dimension pulled over JDBC? A recently-added function wrapper can silently break it.</li><li><b>Stats</b> — did new data land without <code>ANALYZE</code>? Stale stats flip the CBO to a bad join order/distribution.</li><li><b>Dynamic filtering</b> — is it still pruning the fact scan, or did the build side grow past the collection threshold and disable it?</li><li><b>Small files</b> — did a month of streaming writes leave thousands of tiny Parquet files? Run Iceberg <code>OPTIMIZE</code>.</li><li><b>Join distribution</b> — is the small dimension still broadcast?</li></ul> The classic culprit behind 'slow creep with no query change' is <b>small-file accumulation plus stale stats</b>: 15% more data becomes 10× more files and splits. Compact and re-<code>ANALYZE</code> first.",
    stack: ["Trino", "Iceberg", "S3", "PostgreSQL"]
  },
  {
    topic: "trino",
    level: "advanced",
    title: "Join skew silently melting one worker",
    problem: "A partitioned join of two large Iceberg tables runs, but one worker sits at 100% CPU for 20 minutes while the others finish in 30 seconds, and occasionally that worker OOMs. Overall stats look fine. What's happening and how do you fix it at scale?",
    solution: "This is <b>data skew</b>: the join key has a few hot values (a null/unknown <code>customer_id</code>, a mega-account, a default sentinel) so hash-partitioning sends a disproportionate share of rows to one worker's task. That single partition's hash table blows past <code>query.max-memory-per-node</code> → OOM, and its CPU dominates wall-clock. <b>Fixes:</b> <ul><li>Enable <b>spill</b> so the hot partition can finish instead of dying.</li><li><b>Salt</b> the skewed key (split the hot value into N sub-keys) so it spreads across workers, then re-aggregate.</li><li>Filter or special-case the sentinel/null keys that don't represent real joins.</li></ul> <b>Root-cause tell:</b> uniform table stats hide per-key skew — inspect the key distribution directly. Adding workers won't help; the skewed partition still lands on one of them.",
    stack: ["Trino", "Iceberg", "S3"]
  },
  {
    topic: "trino",
    level: "advanced",
    title: "A 3-hour transform that keeps dying on worker restarts",
    problem: "A required 3-hour transformation in Trino fails ~1 in 3 runs because a spot-instance worker gets reclaimed mid-query and the whole thing restarts from zero. Moving to Spark would mean rewriting mature SQL. What are the options and their tradeoffs?",
    solution: "Two viable paths. <b>(1) Enable Fault-Tolerant Execution</b> on a dedicated batch cluster: <code>retry-policy=TASK</code> plus an <b>exchange manager</b> spooling intermediates to S3/HDFS, with exchange compression on. Failed tasks then retry from spooled data instead of restarting the query — the SQL is unchanged. Cost: extra I/O makes it slower than in-memory mode, so never run FTE on your interactive cluster. <b>(2) Move it to Spark</b> for native checkpointing/retries if the pipeline is heavy and stateful. <b>Also:</b> stop running fault-sensitive multi-hour work on <i>reclaimable spot workers</i> — use on-demand for the coordinator and critical workers. <b>Decision rule:</b> if the value is the existing SQL, use FTE; if you're already fighting Trino's batch limits repeatedly, that's the signal to use Spark.",
    stack: ["Trino", "Spark", "S3"]
  },
  {
    topic: "trino",
    level: "advanced",
    title: "Cross-cloud federated join: correct but expensive",
    problem: "A federated join pulls a 500M-row table from BigQuery and joins it to a 2B-row Iceberg fact on S3 in one Trino query. It returns correct results but costs a fortune in BigQuery scan bytes + cross-cloud egress and runs for 15 minutes. The business needs it daily. What's wrong with the design and how do you fix it?",
    solution: "Federation is a query-time convenience, not a data-movement strategy — running a 500M-row cross-cloud pull <i>every day</i> is the anti-pattern. <b>What's going wrong:</b> without aggressive pushdown, Trino drags most of the BigQuery table across clouds each run, paying BigQuery's per-byte scan cost and network egress repeatedly. <b>Fixes, in order:</b> <ul><li>Push <b>filters and pre-aggregation</b> into BigQuery so only the needed slice crosses the wire — verify pushdown in <code>EXPLAIN</code>.</li><li>If the BigQuery side is reused daily, <b>materialize it into Iceberg on S3</b> (a scheduled sync) and join locally — federation was the prototype, the pipeline is the product.</li><li>Restrict the join to the incremental window rather than full history.</li></ul> <b>Principle:</b> use federation for exploration and low-frequency joins; for a recurring high-volume cross-cloud join, colocate the data.",
    stack: ["Trino", "BigQuery", "Iceberg", "S3"]
  },
  {
    topic: "trino",
    level: "advanced",
    title: "Small-file storm from a streaming write pipeline",
    problem: "A Flink job writes a Trino-queried Iceberg table every 10 seconds, and after a few weeks interactive queries that were sub-second now take 45s. <code>EXPLAIN ANALYZE</code> shows enormous split-scheduling time and tens of thousands of tiny files. Diagnose and design the durable fix.",
    solution: "This is the <b>small-file problem</b>: frequent streaming commits create millions of tiny Parquet files and Iceberg manifests. Trino must plan a split per file, so coordinator split-generation and per-file open overhead dominate — the CPU cost is in <i>metadata</i>, not data. <b>Durable fix:</b> <ul><li>Run scheduled <b>compaction</b> — Iceberg <code>OPTIMIZE</code> / rewrite-data-files to coalesce into large (~128–512MB) files, plus manifest rewrite/expire-snapshots to trim metadata.</li><li>Have the Flink writer commit <b>less frequently</b> (larger checkpoints) or write to a staging table that a periodic job compacts into the serving table.</li><li>Partition sensibly so pruning stays effective post-compaction.</li></ul> <b>Root-cause tell:</b> query time grew with <i>file count</i>, not data size — a giant split count with tiny per-split rows is the fingerprint. This is a write-side design fix; no amount of Trino tuning cures a table shaped wrong.",
    stack: ["Trino", "Iceberg", "Flink", "S3"]
  },
  {
    topic: "trino",
    level: "advanced",
    title: "Choosing the right engine for a lakehouse platform",
    problem: "You're designing a lakehouse platform on Iceberg/S3. Stakeholders want: interactive BI, heavy nightly ETL, streaming ingestion, ad-hoc federation to Snowflake, and ML feature pipelines. A VP suggests standardizing on one engine 'to keep it simple.' Push back with a defensible engine map.",
    solution: "One engine for everything is a false economy — match the engine to the workload's <b>latency vs fault-tolerance vs API</b> profile: <ul><li><b>Interactive BI + ad-hoc + federation to Snowflake</b> → <b>Trino</b>: in-memory MPP, seconds-latency, many connectors, SQL-only.</li><li><b>Heavy nightly ETL + ML feature pipelines</b> → <b>Spark</b>: fault-tolerant DAG, disk spill, programmatic Scala/Python API for complex/stateful transforms and ML.</li><li><b>Streaming ingestion</b> → <b>Flink</b> (or Kafka Streams): true continuous, stateful, exactly-once — not Trino's Kafka connector.</li></ul> They <b>share one storage layer</b> (Iceberg/S3) and one catalog (Glue/Nessie/Unity), so 'simple' comes from unified data and metadata, not a single compute engine. <b>The pattern:</b> Spark/Flink write and compact Iceberg; Trino serves interactive reads and federation on top. Forcing Trino to do fault-sensitive batch, or Spark to do sub-second interactive BI, fights each engine's core design.",
    stack: ["Trino", "Spark", "Flink", "Iceberg", "S3", "Snowflake"]
  }
);
