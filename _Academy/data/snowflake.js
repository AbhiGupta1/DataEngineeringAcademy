window.TOPICS = window.TOPICS || [];
window.TOPICS.push({
  id: "snowflake",
  name: "Snowflake",
  icon: "❄️",
  color: "#29b5e8",
  tagline: "Cloud-native data platform that decouples storage from compute so many independent clusters query one copy of the data.",
  sections: [
    {
      title: "What Snowflake Is",
      body: "Snowflake is a <b>fully-managed, cloud-native data platform</b> delivered as SaaS. It began as an OLAP data warehouse and grew into a broader <b>Data Cloud</b> (warehousing, engineering, sharing, ML/apps). Its core innovation: <b>decoupling storage from compute</b> while keeping a single logical copy of the data, so many compute clusters read the same tables <b>concurrently without contention</b>. Upstream sits Fivetran/Snowpipe/Kafka; transformation via <b>dbt</b> or Snowpark runs inside it (ELT); downstream feeds Tableau/Power BI/Looker."
    },
    {
      title: "Three-Layer Architecture",
      body: "Snowflake splits into three independently-scaled layers:<ul><li><b>Storage</b> — data in compressed columnar <b>micro-partitions</b> in cloud object store (S3/GCS/Azure Blob); one logical copy.</li><li><b>Compute</b> — <b>virtual warehouses</b>, MPP clusters that execute queries; the only thing that burns credits while running.</li><li><b>Cloud Services</b> — the <b>brain</b>: authentication, RBAC, query parsing/optimization, metadata (partition min/max), transactions, and the result cache.</li></ul>It's a hybrid of shared-disk (one copy of data) and shared-nothing (MPP over local caches)."
    },
    {
      title: "Virtual Warehouses",
      body: "A named, resizable MPP compute cluster — the <b>only</b> object that consumes credits while running. <b>T-shirt sizing</b> XS→6XL, each step ~2× compute and credits/hr. <b>Auto-suspend</b> stops billing after idle; <b>auto-resume</b> restarts on the next query (per-second billing, 60s minimum). Give each workload (ETL vs BI vs DS) its own warehouse so they never contend. Enterprise adds <b>multi-cluster</b> warehouses that scale OUT under concurrency.",
      code: {
        lang: "sql",
        src: "CREATE WAREHOUSE bi_wh\n  WAREHOUSE_SIZE = 'MEDIUM'\n  AUTO_SUSPEND = 60      -- idle seconds -> suspend (stop billing)\n  AUTO_RESUME  = TRUE\n  MIN_CLUSTER_COUNT = 1  -- scale OUT for concurrency\n  MAX_CLUSTER_COUNT = 5\n  SCALING_POLICY = 'STANDARD';\n\nALTER WAREHOUSE bi_wh SET WAREHOUSE_SIZE = 'LARGE'; -- resize instantly"
      }
    },
    {
      title: "Micro-Partitions & Pruning",
      body: "Snowflake auto-stores data in immutable, compressed, <b>columnar micro-partitions</b> (~50–500 MB uncompressed) — you never manage them. Each carries metadata: <b>min/max, distinct & null counts</b> per column. <b>Pruning</b> is the main perf lever: the optimizer skips any micro-partition whose min/max can't satisfy a <code>WHERE</code> predicate, scanning only relevant partitions. Filter on columns correlated with load order to keep pruning effective. Metadata also gives instant <code>COUNT(*)</code>/<code>MIN</code>/<code>MAX</code> with no scan."
    },
    {
      title: "Clustering Keys",
      body: "For <b>very large</b> tables (multi-TB) whose queries filter/join on a column that has drifted out of natural order, declare a <b>clustering key</b> — Snowflake's background auto-clustering service keeps those columns physically co-located to preserve pruning (costs serverless credits). Choose <b>low-to-moderate cardinality</b> columns used in filters (e.g. <code>event_date</code>, <code>region</code>), not unique IDs. Small tables don't need it. Check quality with <code>SYSTEM$CLUSTERING_INFORMATION</code> (watch clustering depth/overlap).",
      code: {
        lang: "sql",
        src: "ALTER TABLE fact_sales CLUSTER BY (event_date, region);\nSELECT SYSTEM$CLUSTERING_INFORMATION('fact_sales','(event_date, region)');\n\n-- For high-cardinality point lookups, use Search Optimization instead:\nALTER TABLE dim_user ADD SEARCH OPTIMIZATION;"
      }
    },
    {
      title: "The Three Caches",
      body: "<ul><li><b>Result cache</b> — Cloud Services, <b>24h</b>; identical query on unchanged data returns instantly with <b>zero compute</b> (no warehouse, no credits). Account-global.</li><li><b>Metadata cache</b> — micro-partition min/max & stats; powers pruning and instant COUNT/MIN/MAX without scanning.</li><li><b>Warehouse-local SSD cache</b> — each running warehouse caches raw micro-partitions on local SSD; warm queries skip object-storage reads. <b>Discarded on suspend</b>, so over-aggressive auto-suspend hurts warm performance.</li></ul>"
    },
    {
      title: "Time Travel & Fail-safe",
      body: "<b>Time Travel</b> lets you query/restore/clone data as of a past point within a retention window: <b>1 day (Standard) up to 90 days (Enterprise)</b>. Powers <code>AT</code>/<code>BEFORE</code>, <code>UNDROP</code>, and clone-from-past. <b>Fail-safe</b> is a further <b>7-day</b> window after Time Travel expires, recoverable <b>only by Snowflake support</b> — you can't query or disable it. Both increase storage cost. This works because table versions are just metadata pointers over immutable micro-partitions.",
      code: {
        lang: "sql",
        src: "SELECT * FROM orders AT(OFFSET => -3600);          -- 1 hour ago\nSELECT * FROM orders BEFORE(STATEMENT => '<query_id>');\nUNDROP TABLE orders;                                -- restore dropped\nCREATE TABLE ord_snap CLONE orders\n  AT(TIMESTAMP => '2026-07-01 00:00:00'::TIMESTAMP);"
      }
    },
    {
      title: "Zero-Copy Cloning",
      body: "<code>CLONE</code> creates an instant, <b>metadata-only</b> copy of a table/schema/database. The clone points at the <b>same underlying micro-partitions</b> — no data is physically copied and it costs <b>no extra storage</b> until either source or clone is modified (<b>copy-on-write</b>). Spin up full-size dev/test/QA from prod in seconds at near-zero cost, snapshot before risky migrations, or clone-per-CI-branch and tear down.",
      code: {
        lang: "sql",
        src: "CREATE DATABASE dev_db CLONE prod_db;   -- whole DB, instant, 0 storage\nCREATE TABLE orders_test CLONE orders;  -- independent copy-on-write"
      }
    },
    {
      title: "Snowpipe & Snowpipe Streaming",
      body: "<ul><li><b>Bulk COPY INTO</b> — large scheduled batch loads on a user warehouse.</li><li><b>Snowpipe</b> — serverless continuous <b>micro-batch</b> loading triggered by cloud <b>event notifications</b> (file lands → auto-load); billed per-second serverless.</li><li><b>Snowpipe Streaming</b> — ingests <b>rows</b> directly via SDK / Kafka connector with second-level latency and <b>no staged files</b> — true streaming ingestion.</li></ul>",
      code: {
        lang: "sql",
        src: "CREATE PIPE order_pipe AUTO_INGEST=TRUE AS\n  COPY INTO raw_orders FROM @raw_stage FILE_FORMAT=csv_ff;\n-- Cloud event notification triggers the pipe as files arrive."
      }
    },
    {
      title: "Streams & Tasks (CDC pipelines)",
      body: "A <b>Stream</b> is a change-tracking (CDC) object over a table — it records the INSERT/UPDATE/DELETE deltas since last consumed, exposing <code>METADATA$ACTION</code>. A <b>Task</b> is scheduled or triggered SQL. Together they build in-warehouse pipelines: a Task runs on a schedule, gated on <code>SYSTEM$STREAM_HAS_DATA</code> (so it costs <b>nothing when idle</b>), and MERGEs the stream's deltas downstream. Tasks form DAGs via <code>AFTER</code>.",
      code: {
        lang: "sql",
        src: "CREATE STREAM raw_orders_stream ON TABLE raw_orders;\n\nCREATE TASK merge_orders WAREHOUSE=etl_wh SCHEDULE='1 MINUTE'\n  WHEN SYSTEM$STREAM_HAS_DATA('raw_orders_stream') AS\n  MERGE INTO orders t USING raw_orders_stream s ON t.id=s.id\n  WHEN MATCHED AND s.METADATA$ACTION='DELETE' THEN DELETE\n  WHEN MATCHED THEN UPDATE SET t.amount=s.amount\n  WHEN NOT MATCHED THEN INSERT (id,amount) VALUES (s.id,s.amount);\nALTER TASK merge_orders RESUME;   -- tasks start suspended"
      }
    },
    {
      title: "VARIANT & Semi-Structured JSON",
      body: "The <b>VARIANT</b> type natively stores JSON/Avro/Parquet/XML. Snowflake shreds it into <b>columnar sub-columns</b>, so queries over nested data still prune and scan efficiently — no separate NoSQL store and <b>schema evolution is free</b> (new keys just appear). Access with <code>col:path.key::TYPE</code> and explode arrays with <code>LATERAL FLATTEN</code>.",
      code: {
        lang: "sql",
        src: "SELECT raw:user.id::INT             AS user_id,\n       raw:event::STRING            AS event_type,\n       f.value:sku::STRING          AS sku\nFROM events,\n     LATERAL FLATTEN(input => raw:items) f\nWHERE raw:event::STRING = 'purchase';"
      }
    },
    {
      title: "Snowpark",
      body: "<b>Snowpark</b> is a DataFrame API (Python/Java/Scala) whose transformations are lazily compiled to SQL and <b>pushed down</b> to a Snowflake warehouse — <b>data never leaves the platform</b>. Register Python <b>UDFs/UDTFs</b> and stored procedures for custom logic; train on Snowpark-optimized (memory-heavy) warehouses. Lets DS teams do feature engineering without exporting terabytes to a separate Spark cluster, all under one RBAC/governance model.",
      code: {
        lang: "python",
        src: "from snowflake.snowpark.functions import col, sum as sum_\ndf = (session.table('orders')\n        .filter(col('status') == 'paid')\n        .group_by('region')\n        .agg(sum_('amount').alias('revenue')))\ndf.write.mode('overwrite').save_as_table('rev_by_region') # -> SQL"
      }
    },
    {
      title: "RBAC & Roles",
      body: "Access control is <b>role-based</b>: privileges are granted to <b>roles</b>, and roles to users or other roles (a hierarchy) — <b>never directly to users</b>. System roles: <code>ACCOUNTADMIN</code> (top), <code>SECURITYADMIN</code>, <code>SYSADMIN</code>, <code>USERADMIN</code>, <code>PUBLIC</code>. Use <b>FUTURE grants</b> so newly-created objects are auto-granted. A role needs <code>USAGE</code> on the warehouse + database + schema before <code>SELECT</code> on tables.",
      code: {
        lang: "sql",
        src: "CREATE ROLE analyst;\nGRANT USAGE ON WAREHOUSE bi_wh   TO ROLE analyst;\nGRANT USAGE ON DATABASE prod_db  TO ROLE analyst;\nGRANT USAGE ON SCHEMA prod_db.public TO ROLE analyst;\nGRANT SELECT ON ALL TABLES    IN SCHEMA prod_db.public TO ROLE analyst;\nGRANT SELECT ON FUTURE TABLES IN SCHEMA prod_db.public TO ROLE analyst;\nGRANT ROLE analyst TO USER jdoe;"
      }
    },
    {
      title: "Secure Data Sharing & Marketplace",
      body: "<b>Secure Data Sharing</b> gives another Snowflake account <b>live, read-only</b> access to your tables with <b>no data copy or movement</b>. Create a <code>SHARE</code>, grant SELECT on curated (secure) views, then add consumer accounts — they mount it as a read-only database and always see current data, paying only their own compute. For public distribution, publish a listing on the <b>Snowflake Marketplace</b>. Cross-region/cloud sharing uses replication.",
      code: {
        lang: "sql",
        src: "CREATE SHARE sales_share;\nGRANT USAGE  ON DATABASE prod_db TO SHARE sales_share;\nGRANT SELECT ON prod_db.public.rev_by_region TO SHARE sales_share;\nALTER SHARE sales_share ADD ACCOUNTS = partner_acct;"
      }
    },
    {
      title: "Cost / Credit Model",
      body: "<b>Compute</b> is billed in <b>credits</b> = warehouse size × runtime (per-second, 60s minimum), each size doubling the rate (XS=1, S=2, M=4, L=8, XL=16 credits/hr); a credit's dollar value depends on edition/region. <b>Serverless</b> features (Snowpipe, serverless Tasks, auto-clustering, materialized-view maintenance, search optimization) bill separately. <b>Storage</b> is per-TB-month compressed, including Time Travel + Fail-safe copies. <b>Cloud Services</b> is free up to 10% of daily compute. Biggest waste: oversized warehouses and missing auto-suspend."
    },
    {
      title: "Snowflake vs Redshift vs BigQuery",
      body: "<ul><li><b>Redshift</b> — classic clusters couple storage+compute per node (distkeys, vacuum, manual tuning); RA3 + Serverless narrowed the gap but Snowflake needs far less admin and decouples fully.</li><li><b>BigQuery</b> — serverless, no warehouses to size, scan-based per-TB pricing by default; great for pure pay-per-query, but Snowflake gives predictable per-second compute and fine-grained warehouse isolation.</li><li><b>Snowflake</b> — explicit, isolated, auto-managed compute + best-in-class data sharing.</li></ul>"
    }
  ],
  flashcards: [
    { front: "Snowflake's three architectural layers?", back: "Storage (micro-partitions in blob), Compute (virtual warehouses), Cloud Services (auth, optimize, metadata, cache). Each scales independently." },
    { front: "What is a virtual warehouse?", back: "A named, resizable MPP compute cluster — the only object that burns credits while running queries. Give each workload its own." },
    { front: "Auto-suspend vs auto-resume?", back: "Auto-suspend stops billing after N idle seconds; auto-resume restarts on the next query. Per-second billing, 60s minimum." },
    { front: "Scale UP vs scale OUT?", back: "Scale UP = bigger warehouse size for one heavy query. Scale OUT = multi-cluster for many concurrent users/queries." },
    { front: "What is a micro-partition?", back: "Auto-created immutable compressed columnar unit (~50–500 MB) with min/max/count metadata per column. You never manage them." },
    { front: "What is partition pruning?", back: "Optimizer skips micro-partitions whose min/max metadata can't match a WHERE predicate — the main performance lever." },
    { front: "When do you add a clustering key?", back: "Only on very large (multi-TB) tables filtering on a low-to-moderate cardinality column that has drifted out of natural order." },
    { front: "For high-cardinality point lookups, use...?", back: "Search Optimization Service (ALTER TABLE ... ADD SEARCH OPTIMIZATION), not a clustering key." },
    { front: "Name Snowflake's three caches.", back: "Result cache (24h, 0 credits), metadata cache (pruning + instant COUNT/MIN/MAX), warehouse-local SSD cache (lost on suspend)." },
    { front: "Time Travel vs Fail-safe?", back: "Time Travel: you query/restore past data, 1–90 days. Fail-safe: extra 7 days, Snowflake-support-only, non-queryable, can't disable." },
    { front: "What is zero-copy cloning?", back: "Instant metadata-only copy sharing the same micro-partitions; costs no storage until source or clone is modified (copy-on-write)." },
    { front: "Snowpipe vs Snowpipe Streaming?", back: "Snowpipe = serverless event-driven micro-batch file loading. Snowpipe Streaming = row-level ingestion via SDK/Kafka, sub-minute, no staged files." },
    { front: "What is a Stream in Snowflake?", back: "A CDC object recording INSERT/UPDATE/DELETE deltas on a table since last consumed, exposing METADATA$ACTION." },
    { front: "How do Tasks avoid wasting credits?", back: "Gate with WHEN SYSTEM$STREAM_HAS_DATA(...) so the task skips (costs nothing) when there are no changes." },
    { front: "How do you query nested JSON in a VARIANT?", back: "col:path.key::TYPE for fields; LATERAL FLATTEN(input => col:arr) to explode arrays." },
    { front: "What is Snowpark?", back: "DataFrame API (Python/Java/Scala) compiled to SQL and pushed down to a warehouse — data never leaves Snowflake." },
    { front: "RBAC golden rule in Snowflake?", back: "Grant privileges to roles, roles to users/roles — never grant privileges directly to users. Use FUTURE grants for new objects." },
    { front: "What is Secure Data Sharing?", back: "Live, read-only access to your tables from another account with no data copy or movement; consumer pays only its own compute." },
    { front: "How are compute credits calculated?", back: "size × runtime (per-second, 60s min); each size doubles the rate (XS=1, S=2, M=4, L=8, XL=16 credits/hr)." },
    { front: "Snowflake vs BigQuery in one line?", back: "BigQuery is serverless with scan-based per-TB pricing; Snowflake gives explicit, isolated, per-second-billed compute + strong data sharing." }
  ],
  quiz: [
    { q: "Which object is the ONLY one that consumes credits while running queries?", options: ["Micro-partition", "Virtual warehouse", "Cloud Services layer", "Stream"], answer: 1, explain: "Virtual warehouses (compute) burn credits while running; storage and cloud services are billed differently." },
    { q: "What is the primary performance mechanism enabled by micro-partition metadata?", options: ["Indexing", "Pruning", "Sharding", "Vacuuming"], answer: 1, explain: "Min/max metadata lets the optimizer skip (prune) partitions that can't match a predicate." },
    { q: "You have ONE slow query with heavy sorts spilling to disk. Best fix?", options: ["Add more clusters (scale out)", "Increase warehouse size (scale up)", "Add a clustering key", "Enable result cache"], answer: 1, explain: "Scale UP adds memory/nodes to a single cluster for a heavy query; scale OUT is for concurrency." },
    { q: "How long does the result cache retain query results?", options: ["1 hour", "24 hours", "7 days", "90 days"], answer: 1, explain: "The Cloud-Services result cache lasts 24 hours; identical queries on unchanged data cost zero compute." },
    { q: "Fail-safe recovery is performed by...?", options: ["The account admin via UNDROP", "Any user with Time Travel", "Only Snowflake support", "An automated task"], answer: 2, explain: "Fail-safe is a 7-day, non-queryable window recoverable only by Snowflake support after Time Travel expires." },
    { q: "What makes a zero-copy clone cost near-zero storage initially?", options: ["It compresses harder", "It shares the source's micro-partitions (copy-on-write)", "It stores only column headers", "It uses Fail-safe storage"], answer: 1, explain: "The clone references the same immutable micro-partitions; storage grows only as data changes." },
    { q: "Which ingestion method gives row-level, sub-minute latency with no staged files?", options: ["COPY INTO", "Snowpipe (auto-ingest)", "Snowpipe Streaming", "External table"], answer: 2, explain: "Snowpipe Streaming ingests rows directly via SDK/Kafka connector; classic Snowpipe still stages files." },
    { q: "A Task should skip execution (and cost nothing) when no changes exist. How?", options: ["SCHEDULE = '0 MINUTE'", "WHEN SYSTEM$STREAM_HAS_DATA(...)", "AUTO_SUSPEND on the task", "ON_ERROR = SKIP"], answer: 1, explain: "Gating the task with SYSTEM$STREAM_HAS_DATA skips runs when the stream has no deltas." },
    { q: "Which is the correct way to explode a JSON array in a VARIANT column?", options: ["UNNEST(col)", "LATERAL FLATTEN(input => col:arr)", "EXPLODE(col)", "CROSS APPLY col"], answer: 1, explain: "LATERAL FLATTEN expands arrays/objects in VARIANT data into rows." },
    { q: "In Snowflake RBAC, privileges should be granted to...?", options: ["Users directly", "Roles", "Warehouses", "Schemas"], answer: 1, explain: "Privileges go to roles; roles go to users/roles. Never grant privileges directly to users." },
    { q: "What does Secure Data Sharing physically do to the shared data?", options: ["Copies it nightly to the consumer", "Replicates it into the consumer's storage", "Nothing — consumer reads the live original", "Exports it to S3"], answer: 2, explain: "Sharing exposes live data with no copy or movement; the consumer queries the original and pays only its own compute." },
    { q: "Which credit rate is correct for warehouse sizes?", options: ["All sizes cost 1 credit/hr", "Each size step roughly doubles credits/hr", "Larger = fewer credits", "Credits depend only on rows scanned"], answer: 1, explain: "XS=1, S=2, M=4, L=8, XL=16 credits/hr — each step ~2× (per-second billing, 60s min)." },
    { q: "For fast equality lookups on a HIGH-cardinality column, which feature helps most?", options: ["Clustering key", "Search Optimization Service", "Materialized view", "Result cache"], answer: 1, explain: "Search Optimization builds a search access path for selective point lookups on high-cardinality columns." },
    { q: "Snowflake's architecture is best described as...?", options: ["Pure shared-nothing", "Pure shared-disk", "Hybrid: shared-data with MPP compute over local caches", "Single-node"], answer: 2, explain: "One shared copy of data (shared-disk trait) queried by independent MPP warehouses with local caches (shared-nothing trait)." },
    { q: "Compared to BigQuery, Snowflake's compute model is...?", options: ["Serverless with per-TB scan pricing", "Explicit warehouses billed per-second in credits", "Fixed monthly nodes only", "Free below 1 TB"], answer: 1, explain: "BigQuery defaults to serverless per-TB-scan pricing; Snowflake uses explicit, isolated warehouses billed per-second." }
  ],
  qa: [
    { level: "basic", q: "What is Snowflake and how does it differ from a traditional warehouse?", a: "A fully-managed cloud data platform (SaaS) where <b>storage and compute are decoupled</b>. One logical copy of data lives in cloud object storage; many independent virtual warehouses query it. Unlike Teradata/on-prem where storage+compute are fixed together, you scale each independently and give each team its own warehouse with no contention." },
    { level: "basic", q: "Name Snowflake's three layers.", a: "<b>Storage</b> (columnar micro-partitions in S3/GCS/Azure Blob), <b>Compute</b> (virtual warehouses — MPP clusters), and <b>Cloud Services</b> (the brain: auth, RBAC, query optimization, metadata, transactions, result cache). Each scales independently." },
    { level: "basic", q: "What is a virtual warehouse?", a: "A named, resizable MPP compute cluster — the only object that burns credits while running. It reads micro-partitions (or its local SSD cache) and executes queries in parallel. Best practice: separate warehouses per workload (ETL/BI/DS) so they never contend, and suspend when idle." },
    { level: "basic", q: "What do auto-suspend and auto-resume do?", a: "Auto-suspend stops a warehouse after N idle seconds so it stops billing (per-second, 60s minimum). Auto-resume restarts it on the next query. Together they keep cost proportional to usage. Pitfall: too-aggressive suspend repeatedly discards the warehouse SSD cache and hurts warm queries." },
    { level: "basic", q: "What is the result cache?", a: "A Cloud-Services cache of query <b>results</b> kept 24 hours. An identical query on unchanged data returns instantly with <b>zero compute</b> — no warehouse, no credits. It's account-global and independent of which warehouse ran the original." },
    { level: "basic", q: "What is a micro-partition?", a: "Snowflake's automatic storage unit: an immutable, compressed, columnar file (~50–500 MB uncompressed) holding a contiguous set of rows, with per-column min/max/distinct/null metadata. You never create or manage them." },
    { level: "basic", q: "What is Time Travel in one sentence?", a: "The ability to query, restore, or clone data as it existed at a past point within the retention window (1 day Standard, up to 90 days Enterprise), powering AT/BEFORE, UNDROP, and clone-from-past." },
    { level: "intermediate", q: "Explain partition pruning and why it matters.", a: "The optimizer uses each micro-partition's min/max metadata to skip partitions that can't satisfy a WHERE predicate. For <code>WHERE order_date='2026-07-01'</code> only partitions whose date range includes it are scanned. It's <b>the</b> main perf lever — filter on columns correlated with load order, or declare a clustering key to keep pruning effective as the table grows." },
    { level: "intermediate", q: "What is a clustering key and when should you add one?", a: "A declared column set Snowflake keeps physically co-located (via background auto-clustering) to preserve pruning. Only for <b>large</b> (multi-TB) tables where queries filter/join on a column that's drifted out of natural order. Pick low-to-moderate cardinality filter columns (event_date, region), not unique IDs. Small tables don't need it.", code: { lang: "sql", src: "ALTER TABLE fact_sales CLUSTER BY (event_date, region);\nSELECT SYSTEM$CLUSTERING_INFORMATION('fact_sales','(event_date, region)');" } },
    { level: "intermediate", q: "Describe the three caches.", a: "(1) <b>Result cache</b> — 24h, Cloud Services, zero compute for identical queries. (2) <b>Metadata cache</b> — partition min/max & stats for pruning and instant COUNT/MIN/MAX. (3) <b>Warehouse-local SSD cache</b> — each running warehouse caches raw partitions; warm queries skip object storage. Suspending discards it." },
    { level: "intermediate", q: "Time Travel vs Fail-safe?", a: "Time Travel lets <b>you</b> query/restore/clone past data within 1–90 days (AT/BEFORE/UNDROP/clone). Fail-safe is a further <b>7-day</b> window after Time Travel expires, recoverable <b>only by Snowflake support</b> — non-queryable, can't be disabled. Both add storage cost." },
    { level: "intermediate", q: "What is zero-copy cloning and a common use?", a: "A metadata-only copy created instantly with CLONE; it shares the source's micro-partitions and costs no storage until either side changes (copy-on-write). Use it to spin up full-size dev/test/QA from prod in seconds at near-zero cost, or clone-per-CI-branch.", code: { lang: "sql", src: "CREATE DATABASE dev CLONE prod;   -- instant, 0 storage until modified" } },
    { level: "intermediate", q: "Snowpipe vs bulk COPY vs Snowpipe Streaming?", a: "Bulk <code>COPY INTO</code>: large scheduled batch on a user warehouse. Snowpipe: serverless event-driven micro-batch file loading (file lands → auto-load). Snowpipe Streaming: row-level ingestion via SDK/Kafka connector, sub-minute latency, no staged files." },
    { level: "intermediate", q: "What are Streams and Tasks and how do they combine?", a: "A Stream is a CDC object recording INSERT/UPDATE/DELETE deltas on a table. A Task is scheduled/triggered SQL. A Task runs on a schedule, gated on <code>SYSTEM$STREAM_HAS_DATA</code> (costing nothing when idle), and MERGEs the stream's deltas downstream. Tasks form DAGs via AFTER.", code: { lang: "sql", src: "CREATE STREAM s ON TABLE raw_orders;\nCREATE TASK t WAREHOUSE=etl_wh SCHEDULE='1 MINUTE'\n  WHEN SYSTEM$STREAM_HAS_DATA('s') AS MERGE INTO orders ...;" } },
    { level: "advanced", q: "How does Snowflake get ACID transactions over immutable columnar files?", a: "DML writes <b>new</b> micro-partitions; the Cloud Services metadata layer atomically swaps which partitions make up the table's current version. Because table versions are just metadata pointers over immutable files, Snowflake gets snapshot isolation, cheap Time Travel (old pointers retained), and zero-copy clones (shared pointers). Commit = pointer flip, no in-place mutation." },
    { level: "advanced", q: "A query on a huge table is slow despite a clustering key. How do you diagnose?", a: "Check <code>SYSTEM$CLUSTERING_INFORMATION</code> for clustering depth/overlap (high overlap = poor pruning). In the Query Profile look at partitions scanned vs total (near 100% = bad pruning), spilling to local/remote storage (undersized → scale UP), and exploding joins. Confirm the filter uses the clustering column and isn't wrapped in a function that defeats pruning." },
    { level: "advanced", q: "Scale UP vs scale OUT — when do you use each?", a: "Scale UP (bigger WAREHOUSE_SIZE) adds nodes/memory to a single cluster — for a single heavy query that's slow or spilling. Each step ~2× credits. Scale OUT (multi-cluster, MAX_CLUSTER_COUNT>1) adds parallel clusters — for many concurrent queries queuing. Snowflake auto-adds/removes clusters by queue depth and scaling policy." },
    { level: "advanced", q: "Walk through Snowflake's cost model.", a: "Compute = credits = size × runtime (per-second, 60s min), each size doubling the rate (XS=1…XL=16 credits/hr); credit $ depends on edition/region. Serverless features (Snowpipe, serverless Tasks, auto-clustering, MV maintenance, search optimization) bill separately. Storage = per-TB-month compressed, incl. Time Travel + Fail-safe. Cloud Services free up to 10% of daily compute." },
    { level: "advanced", q: "How do you speed up selective lookups on a high-cardinality column?", a: "A clustering key suits range/low-cardinality filters, not high-cardinality point lookups. Enable the <b>Search Optimization Service</b> (<code>ALTER TABLE ... ADD SEARCH OPTIMIZATION</code>) which builds a persistent search access path for equality/IN (and even semi-structured fields), trading serverless build/maintenance credits + storage for fast selective queries." },
    { level: "advanced", q: "Materialized views vs dynamic tables?", a: "A materialized view is a precomputed, auto-maintained single-table result Snowflake transparently rewrites queries to use (no joins, limited functions, maintenance cost on churn). Dynamic tables are declarative pipelines defined by a query + target lag; Snowflake incrementally refreshes them and they support joins/complex logic — the modern choice for multi-table transforms." },
    { level: "scenario", q: "ETL and the exec dashboard both hit Snowflake at 8 AM and everything crawls. Fix it.", a: "They're sharing one warehouse. Give each its own: an ETL_WH (larger, scale-up for the heavy load) and a BI_WH (multi-cluster, scale-out for concurrent users). Shared storage means both read the same tables with zero contention. Set sane AUTO_SUSPEND on ETL and multi-cluster (min 1, max N) on BI so it scales out only at peak." },
    { level: "scenario", q: "Someone ran DELETE without a WHERE on a 2 TB table. Recover with minimal downtime.", a: "Use Time Travel. Clone or restore the pre-delete state: <code>CREATE TABLE tbl_recovered CLONE tbl BEFORE(STATEMENT => '<delete_query_id>')</code> then swap, or re-insert from <code>tbl BEFORE(STATEMENT => ...)</code>. No backups needed within retention. If Time Travel expired, it's in Fail-safe (7 days) — contact Snowflake support (slow, last resort)." },
    { level: "scenario", q: "Give a partner live access to one curated table without nightly file drops.", a: "Use Secure Data Sharing: create a SHARE, grant USAGE on the DB/schema and SELECT on a secure view, then ALTER SHARE ... ADD ACCOUNTS. The partner mounts a read-only database and always sees live data with no copy, no ETL, and pays only their own compute. For public distribution, publish a Marketplace listing.", code: { lang: "sql", src: "CREATE SHARE p;\nGRANT USAGE ON DATABASE prod_db TO SHARE p;\nGRANT SELECT ON prod_db.public.rev_view TO SHARE p;\nALTER SHARE p ADD ACCOUNTS = partner_acct;" } },
    { level: "scenario", q: "Build a near-real-time CDC pipeline from Kafka into clean marts.", a: "The Snowflake Kafka connector (Snowpipe Streaming) writes rows into a raw landing table with second-level latency. A Stream captures new rows; a Task (schedule 1 MINUTE, gated on SYSTEM$STREAM_HAS_DATA) MERGEs deltas into staging. dbt (running in Snowflake, orchestrated by Airflow) builds star-schema marts. BI reads from a dedicated multi-cluster BI_WH.", code: { lang: "sql", src: "CREATE STREAM raw_s ON TABLE raw_orders;\nCREATE TASK merge_t WAREHOUSE=etl_wh SCHEDULE='1 MINUTE'\n  WHEN SYSTEM$STREAM_HAS_DATA('raw_s') AS MERGE INTO stg_orders ...;" } },
    { level: "scenario", q: "DS team wants feature engineering on TB of warehouse data without a separate Spark cluster.", a: "Use Snowpark for Python: DataFrame transforms are lazily compiled to SQL and pushed down to a warehouse — data never leaves Snowflake. Register Python UDFs/UDTFs for custom logic, train on Snowpark-optimized (memory-heavy) warehouses, and persist features to tables under the same RBAC/governance as the rest of the platform." },
    { level: "scenario", q: "Product emits nested, evolving JSON. Enable SQL analytics without a rigid schema or a NoSQL store.", a: "Land raw JSON into a VARIANT column via Snowpipe auto-ingest. Snowflake shreds VARIANT into columnar sub-columns so queries still prune. Analysts use <code>raw:path::type</code> and LATERAL FLATTEN to explode arrays; a Task or dynamic table projects hot fields into typed columns for BI. New JSON keys just appear — schema evolution is free.", code: { lang: "sql", src: "SELECT raw:user.id::INT, f.value:sku::STRING\nFROM events, LATERAL FLATTEN(input => raw:items) f;" } }
  ],
  scenarios: [
    { title: "Near-real-time CDC: Kafka → Snowpipe Streaming → Streams/Tasks → dbt", problem: "Order events flow through Kafka; the business wants dashboards no more than a couple minutes stale, with clean dimensional marts.", solution: "The Snowflake Kafka connector (Snowpipe Streaming mode) writes rows into raw_orders with second-level latency (no staged files). A Stream on raw_orders captures new rows; a Task (SCHEDULE '1 MINUTE', gated on SYSTEM$STREAM_HAS_DATA so it costs nothing when idle) MERGEs deltas into cleansed staging. dbt (running in Snowflake, orchestrated by Airflow/dbt Cloud) builds star-schema marts. BI reads from a dedicated multi-cluster BI_WH.", stack: ["Kafka", "Snowpipe Streaming", "Streams & Tasks", "dbt", "Airflow"] },
    { title: "Instant, safe dev/test environments from production", problem: "Engineers need realistic full-scale data to test migrations, but copying multi-TB prod is slow and costs storage.", solution: "Zero-copy clone the whole prod database (CREATE DATABASE dev CLONE prod) — instant, no storage until modified. Each engineer clones a sandbox, runs destructive tests, and drops it. CI clones per branch, runs dbt tests against real data, and tears down. Combine with Time Travel clones to reproduce a bug against yesterday's exact data.", stack: ["Snowflake cloning", "Time Travel", "dbt", "GitHub Actions"] },
    { title: "Semi-structured event analytics at scale", problem: "Product emits nested JSON with a varying schema; analysts want SQL over it without a rigid upfront schema and without a separate NoSQL store.", solution: "Land raw JSON into a VARIANT column via Snowpipe auto-ingest. Snowflake stores VARIANT in columnar sub-columns so queries still prune. Analysts use raw:path::type and LATERAL FLATTEN to explode arrays; a scheduled Task or dynamic table projects hot fields into typed columns for BI. Schema evolution is free — new keys just appear.", stack: ["Snowpipe", "VARIANT/FLATTEN", "Dynamic Tables", "Tableau"] },
    { title: "In-warehouse ML feature engineering with Snowpark", problem: "A data science team wants to build features from warehouse data without exporting terabytes to a separate Spark cluster.", solution: "Use Snowpark for Python: DataFrame transformations are lazily compiled to SQL and pushed down to a warehouse — data never leaves the platform. Register Python UDFs/UDTFs and stored procedures for custom logic; train on Snowpark-optimized warehouses. Persist features to tables consumed by the model, all under one RBAC/governance model.", stack: ["Snowpark (Python)", "Snowflake UDFs", "Virtual warehouses", "RBAC"] }
  ]
});
