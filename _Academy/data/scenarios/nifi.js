window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "nifi",
    level: "beginner",
    title: "SFTP source overwhelms a slow database sink",
    problem: "A <code>FetchSFTP</code> processor pulls files fast, but the downstream <code>PutDatabaseRecord</code> can only commit ~200 records/sec. Files pile up and NiFi's heap climbs toward OOM. You must stop the flow from consuming unbounded memory. What do you configure and why?",
    solution: "Set <b>backpressure</b> on the connection feeding <code>PutDatabaseRecord</code> — lower the <b>Object Threshold</b> (default 10,000) and <b>Size Threshold</b> (default 1 GB) to values your heap and disk can hold. When the queue crosses either limit, NiFi <b>pauses the upstream</b> processor automatically; it propagates backward so the SFTP fetch throttles itself. Nothing is lost because queued FlowFiles are persisted in the FlowFile + Content repos, not held in heap. The gotcha: backpressure is per-connection, so put it on the connection <i>into</i> the slow sink, not somewhere upstream.",
    stack: ["NiFi"]
  },
  {
    topic: "nifi",
    level: "beginner",
    title: "Expedite VIP orders through a shared queue",
    problem: "All orders flow through one connection into a batch writer, but orders tagged <code>tier=platinum</code> must be processed before standard ones during a backlog. You cannot split the flow into separate pipelines. How do you make high-value FlowFiles jump the line?",
    solution: "In <code>UpdateAttribute</code> set a numeric <code>priority</code> attribute (platinum &rarr; 1, standard &rarr; 5), then attach the <b>PriorityAttribute</b> prioritizer to the shared connection. The queue reorders so lower-priority-number FlowFiles are served first. This is pure ordering within one queue — it does not add throughput, so if platinum volume alone exceeds sink capacity you still need more concurrency or hard isolation. FIFO is the default; without a prioritizer a backlog is served in arrival order regardless of tier.",
    stack: ["NiFi"]
  },
  {
    topic: "nifi",
    level: "beginner",
    title: "Filter paid orders without splitting the batch",
    problem: "A FlowFile contains 5,000 JSON order records. You need only those with <code>status = 'PAID'</code> to continue downstream. A colleague suggests <code>SplitJson</code> into 5,000 FlowFiles then <code>RouteOnAttribute</code>. Why is that wrong, and what's the right tool?",
    solution: "Splitting into one FlowFile per record explodes overhead — 5,000 FlowFile repo writes, provenance events, and queue entries per batch — and can crush the cluster. Use <b>record-oriented</b> processing: <code>QueryRecord</code> with a JSON reader/writer and the SQL <code>SELECT * FROM FLOWFILE WHERE status = 'PAID'</code>. Each property becomes a named relationship, so filtering happens on the whole batch in one pass. The record stays one FlowFile of many records — dramatically less overhead and memory than the split-transform-merge anti-pattern.",
    stack: ["NiFi"]
  },
  {
    topic: "nifi",
    level: "beginner",
    title: "GetFile vs ListFile+FetchFile on a cluster",
    problem: "You deploy a flow that used <code>GetFile</code> on a single node onto a 4-node cluster reading a shared NFS mount. Now files are processed multiple times or deleted out from under other nodes. What's the fix?",
    solution: "<code>GetFile</code> pulls <i>and deletes</i> from a directory and every node runs it — on shared storage that means duplicate pulls and races. Replace it with the <b>ListFile + FetchFile</b> pattern: schedule <code>ListFile</code> <b>On Primary Node</b> (a single lister emits one listing FlowFile per file), load-balance that connection across the cluster, then <code>FetchFile</code> reads content cluster-wide. Only one node lists, work fans out, and no node deletes another's file. This List/Fetch split is the cluster-safe idiom for every source (SFTP, S3, HDFS).",
    stack: ["NiFi cluster"]
  },
  {
    topic: "nifi",
    level: "beginner",
    title: "Prove exactly what a compliance auditor asks",
    problem: "An auditor asks: 'Show me that this specific customer record was received at 14:03, and what its content looked like before and after your PII-masking step.' You have no separate logging pipeline. Can NiFi answer this out of the box?",
    solution: "Yes — this is NiFi's <b>data provenance</b>, on by default. Every action emits a provenance event (RECEIVE, CONTENT_MODIFIED, ROUTE, SEND, DROP) keyed to the FlowFile. Search the Provenance Repository by attribute (e.g. <code>customer_id</code>), open the <b>lineage graph</b>, and for the CONTENT_MODIFIED event inspect content <b>before and after</b> the masking processor — even <b>replay</b> it. The gotcha: provenance retention is bounded by repo size/age settings, so for long audit windows size the Provenance Repository or export events to an external store.",
    stack: ["NiFi"]
  },
  {
    topic: "nifi",
    level: "beginner",
    title: "Shed stale data during a long outage",
    problem: "A downstream API is down for 6 hours. FlowFiles queue up, but the data is only useful for 30 minutes — after that it's noise that will flood the API when it recovers and delay fresh data. How do you prevent replaying hours of stale records?",
    solution: "Set <b>FlowFile Expiration</b> on the queue in front of the API processor to <code>30 mins</code>. NiFi ages off any FlowFile older than that automatically, so when the API recovers only fresh data flows and the backlog doesn't stampede. Pair with <b>backpressure</b> so the queue never grows unbounded and a retry/penalty loop on the <code>failure</code> relationship so transient errors self-heal. The tradeoff to state explicitly: expired data is dropped (a DROP provenance event records it), so only use this where staleness truly makes the data worthless.",
    stack: ["NiFi"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "nifi",
    level: "intermediate",
    title: "Region-split webhook into GDPR-safe Kafka topics",
    problem: "A partner posts order webhooks to one endpoint. Orders must be schema-validated, routed by <code>region</code> for GDPR data residency, and published to region-specific Kafka topics feeding Flink jobs. Invalid payloads must not be lost. Design the flow.",
    solution: "<code>ListenHTTP</code> receives webhooks &rarr; <code>ValidateRecord</code> against a schema from the registry (invalid &rarr; <code>failure</code> to a dead-letter <code>PutS3Object</code>) &rarr; route by region with <code>QueryRecord</code>/<code>RouteOnAttribute</code> &rarr; <code>PublishKafkaRecord</code> to <code>orders-eu</code>, <code>orders-us</code>. Keep it <b>record-oriented</b> end to end so a batch stays one FlowFile. <b>Backpressure</b> protects the flow if Kafka slows; provenance tracks every payload for audit. Let <b>Flink</b> do the stateful streaming compute — NiFi routes and mediates, it does not do heavy processing.",
    stack: ["NiFi", "Kafka", "Flink", "Schema Registry", "S3"]
  },
  {
    topic: "nifi",
    level: "intermediate",
    title: "Incremental Postgres → Snowflake, triggered into Airflow",
    problem: "Incrementally pull new rows from an on-prem Postgres into Snowflake hourly, then run dbt transforms — but only after the hour's data has fully landed. How do you wire NiFi and Airflow without polling or races?",
    solution: "<code>QueryDatabaseTable</code> (stateful — tracks max <code>updated_at</code> in ZooKeeper-backed state) pulls deltas through a <code>DBCPConnectionPool</code> &rarr; <code>ConvertRecord</code> to Parquet &rarr; <code>PutS3Object</code> into a Snowflake external stage. When the partition is complete, NiFi writes a <b>landing marker</b> and calls Airflow's REST API with <code>InvokeHTTP</code> to trigger the DAG. Airflow runs <code>COPY INTO</code> + dbt. The clean division: <b>NiFi owns extract-and-land</b>, <b>Airflow owns schedule-and-depend</b>. The explicit trigger avoids Airflow polling S3 and racing a half-written partition.",
    stack: ["NiFi", "Postgres", "S3", "Snowflake", "Airflow", "dbt"]
  },
  {
    topic: "nifi",
    level: "intermediate",
    title: "Consolidate mixed CSV/TSV/JSON into compacted Avro",
    problem: "Vendors drop CSV, TSV, and JSON files onto SFTP at random sizes and times; the lake needs uniform, compacted Avro with a governed schema, and each vendor file must be provably processed once. Build it on a cluster.",
    solution: "<code>ListSFTP</code> (On Primary Node) &rarr; load-balanced connection &rarr; <code>FetchSFTP</code> reads content cluster-wide &rarr; <code>ConvertRecord</code> (reader chosen by <code>mime.type</code>, Avro writer bound to a registry schema) &rarr; <code>MergeContent</code>/<code>MergeRecord</code> compacts small files into ~256 MB blobs &rarr; <code>PutHDFS</code>/<code>PutS3Object</code>. Backpressure and prioritizers keep the SFTP source from overwhelming the cluster. <b>Provenance</b> proves each vendor file was processed exactly once, and merging before egress avoids the small-files problem downstream query engines hate.",
    stack: ["NiFi cluster", "SFTP", "Avro", "HDFS/S3", "Schema Registry"]
  },
  {
    topic: "nifi",
    level: "intermediate",
    title: "NiFi vs Kafka Connect for CDC ingestion",
    problem: "You need change-data-capture from 12 MySQL tables into Kafka. The platform team asks: 'Just use NiFi's CaptureChangeMySQL — why add Debezium/Kafka Connect?' When is each the right call?",
    solution: "For <b>pure, high-fidelity CDC</b> (log-based, ordered, exactly-once-ish, schema evolution) prefer <b>Debezium on Kafka Connect</b> — it's purpose-built, reads the binlog, and integrates with Schema Registry. Reach for <b>NiFi</b> when you need <b>content-based routing, mediation across heterogeneous protocols, enrichment, and runtime-editable visual flows with lineage</b> around the CDC stream. A common hybrid: Debezium &rarr; Kafka &rarr; <code>ConsumeKafkaRecord</code> in NiFi for routing/masking/fan-out to S3/DBs. Don't force NiFi to be a binlog reader when a specialized connector does it better; use NiFi for the messy any-to-any middle.",
    stack: ["NiFi", "Kafka Connect", "Debezium", "MySQL", "Schema Registry"]
  },
  {
    topic: "nifi",
    level: "intermediate",
    title: "Enrich streaming records with a slowly-changing dimension",
    problem: "Clickstream events arriving via <code>ConsumeKafkaRecord</code> carry only a <code>product_id</code>; downstream needs product name and category from a Postgres dimension table that changes a few times a day. Per-record JDBC lookups would hammer the DB. How do you enrich efficiently?",
    solution: "Use <code>LookupRecord</code> with a <b>DatabaseRecordLookupService</b> (or a <code>SimpleKeyValueLookupService</code> refreshed periodically) so enrichment happens on the whole record batch against a <b>cached</b> lookup, not one query per event. Set a reasonable cache TTL so slowly-changing-dimension updates propagate within minutes without per-event DB load. This is far cheaper than <code>SplitRecord</code> + <code>ExecuteSQL</code> per record. The tradeoff: cached values can be briefly stale — acceptable for an SCD that changes a few times a day; if you need strict freshness, shorten TTL or key off a change stream.",
    stack: ["NiFi", "Kafka", "Postgres"]
  },
  {
    topic: "nifi",
    level: "intermediate",
    title: "Partition records to Kafka by key without splitting",
    problem: "A FlowFile holds a mixed batch of events for many <code>customer_id</code>s. Downstream ordering per customer requires each event published to Kafka with <code>customer_id</code> as the message key so it lands on a consistent partition. You want to avoid one-FlowFile-per-event. How?",
    solution: "Use <code>PublishKafkaRecord</code> and set its <b>message key field</b> (or a Kafka key attribute) to <code>customer_id</code> — it reads the batch with a Record Reader and keys each produced message individually, so events for a customer hash to the same partition and preserve order, all from one FlowFile. If you also need physical grouping first, <code>PartitionRecord</code> on <code>customer_id</code> splits the batch into per-key FlowFiles with a <code>partition.value</code> attribute. Prefer the record-aware publisher: it gives per-message keys without exploding FlowFile count.",
    stack: ["NiFi", "Kafka", "Schema Registry"]
  },
  {
    topic: "nifi",
    level: "intermediate",
    title: "Promote a flow from dev to prod without editing logic",
    problem: "Your ingestion flow works in dev. Prod uses different Kafka brokers, a different S3 bucket, and real credentials. A teammate wants to copy-paste the canvas and hand-edit properties in prod. Why is that dangerous, and what's the disciplined path?",
    solution: "Hand-editing invites drift and leaked secrets, and there's no rollback. Instead: version the Process Group in <b>NiFi Registry</b>, and move all environment-specific values into a <b>Parameter Context</b> (with <b>sensitive</b> parameters for credentials). Dev and prod share identical <i>logic</i>; only the bound parameter context differs. Promote by importing the same flow version into the prod Registry and deploying via the Toolkit <b>CLI</b> (<code>pg-import</code>). You get diff, rollback, and reproducibility — config lives in parameters, logic stays under version control.",
    stack: ["NiFi", "NiFi Registry", "Kafka", "S3"]
  },
  {
    topic: "nifi",
    level: "intermediate",
    title: "Land hourly Parquet from a nested JSON API",
    problem: "A REST API returns deeply nested JSON orders; you need only paid orders, flattened, landed as hourly Parquet in S3 for Athena. Keep it efficient at 50 GB/day. Build the flow.",
    solution: "<code>InvokeHTTP</code> (or <code>ConsumeKafkaRecord</code>) &rarr; <code>JoltTransformJSON</code> to flatten the nesting &rarr; <code>QueryRecord</code> with <code>SELECT ... WHERE status = 'PAID'</code> (JSON reader, <b>Parquet writer</b>) &rarr; <code>MergeRecord</code> binning by ~128 MB / 5 min to avoid small files &rarr; <code>PutS3Object</code> keyed <code>orders/${now():format('yyyy/MM/dd/HH')}/${uuid}.parquet</code>. Everything is <b>record-oriented</b>, so it stays cheap at volume. The hourly-partitioned key + merged file size is what keeps Athena scans fast and cost low — unmerged tiny Parquet files would wreck query performance.",
    stack: ["NiFi", "S3", "Parquet", "Athena"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "nifi",
    level: "advanced",
    title: "500 flaky edge devices with provable chain-of-custody",
    problem: "Ingest telemetry from 500 factory sensors over MQTT; connectivity is intermittent (devices go offline for hours) and compliance requires proof of exactly what data arrived and when, with the flow reproducible across audits. Design end to end and name the failure modes you're guarding against.",
    solution: "Run <b>MiNiFi</b> (C++ for constrained gateways) at each site consuming MQTT locally and <b>buffering to disk when offline</b> — no data loss during outages. Ship to a central <b>NiFi cluster</b> over <b>Site-to-Site</b> (secure, compressed, backpressure-aware, auto load-balanced across nodes). In NiFi: <code>ValidateRecord</code> against an <b>AvroSchemaRegistry</b>, drop malformed via <code>RouteOnAttribute</code>, enrich with device metadata via <code>LookupRecord</code>, <code>MergeRecord</code> into 5-min Parquet bins &rarr; <code>PutS3Object</code>. <b>Per-FlowFile provenance</b> is the chain-of-custody; <b>NiFi Registry</b> + Parameter Contexts make the flow reproducible. Failure modes covered: offline buffering (MiNiFi disk), node loss (cluster + S2S rebalance), duplicate/late data (idempotent keys + provenance), schema drift (registry validation).",
    stack: ["MiNiFi", "NiFi", "ZooKeeper", "S3", "Avro/Parquet", "Schema Registry"]
  },
  {
    topic: "nifi",
    level: "advanced",
    title: "Data node has stale flow after a network partition",
    problem: "After a brief network blip, one of five NiFi nodes shows 'disconnected' then rejoins, but operators report it's processing an <i>old</i> version of the flow and some FlowFiles seem stuck. Walk through diagnosis and the correct recovery.",
    solution: "NiFi is <b>zero-master</b>: every node must run an identical flow. On rejoin the <b>Cluster Coordinator</b> (ZooKeeper-elected) compares the node's local <code>flow.json.gz</code> fingerprint against the cluster's; a mismatch means the node was edited or missed a change while partitioned, so it's kept disconnected or reconciled. <b>Fix:</b> stop the offending node, replace its local flow with the cluster's current flow (let it inherit on reconnect), and restart so it rejoins clean. Stuck FlowFiles are safe — they're persisted in that node's FlowFile repo (WAL) and resume from their last queue. The deeper lesson: never hand-edit a single node's flow; drive all changes through the canvas/Registry so fingerprints stay consistent.",
    stack: ["NiFi cluster", "ZooKeeper"]
  },
  {
    topic: "nifi",
    level: "advanced",
    title: "Content Repository disk fills though queues look small",
    problem: "Queue depths on the canvas are modest (a few thousand FlowFiles) yet the <b>Content Repository</b> disk is at 95% and climbing, threatening the whole node. Provenance is enabled. What's the root cause and how do you remediate without data loss?",
    solution: "Content is stored in append-only <b>resource claims</b> that are <b>reference-counted</b>: a claim's bytes persist as long as <i>any</i> live FlowFile <b>or provenance event</b> references it. So even with small queues, retained content can be huge if (a) provenance/content retention windows are long, (b) large claims are pinned by a few slow FlowFiles, or (c) archived content isn't being cleaned. <b>Remediate:</b> tune <code>nifi.content.repository.archive.max.retention.period</code> and <code>archive.max.usage.percentage</code>, shorten provenance retention, and put the Content Repo on its own fast, larger disk (separate from FlowFile and Provenance repos). Copy-on-write is the feature enabling replay — the cost is disk, so size and bound it deliberately.",
    stack: ["NiFi"]
  },
  {
    topic: "nifi",
    level: "advanced",
    title: "One tenant starves a shared multi-tenant flow",
    problem: "A shared ingestion flow serves 30 tenants. One tenant's traffic spike consumes nearly all processor threads and queue capacity, and every other tenant's latency blows past SLA. Prioritization alone hasn't fixed it. What's the real fix and its tradeoff?",
    solution: "Prioritizers only reorder <i>within</i> a queue — they don't grant capacity, so a single hot tenant sharing one connection and thread pool still starves others. For SLA isolation you need <b>resource isolation</b>: <code>RouteOnAttribute</code> (or <code>PartitionRecord</code>) on <code>tenant_id</code> into <b>separate Process Groups / connections</b>, each with its own <b>Concurrent Tasks</b>, <b>backpressure</b> limits, and <b>FlowFile Expiration</b>. The noisy tenant now backs up only its own lane. Combine with <b>PriorityAttribute</b> inside each lane for VIP ordering. Tradeoff: more flows to operate and you must cap the hot lane's concurrency so it can't starve the shared thread pool — consider a dedicated node group or separate cluster for the largest tenants.",
    stack: ["NiFi cluster"]
  },
  {
    topic: "nifi",
    level: "advanced",
    title: "Exactly-once landing to S3 despite retries and node loss",
    problem: "A NiFi cluster lands events to S3, then publishes a 'partition ready' event to Kafka to trigger Spark. During a node failure some FlowFiles were reprocessed, and Spark ran on a partition twice — producing duplicate downstream rows. How do you get effective exactly-once?",
    solution: "NiFi guarantees <b>at-least-once</b> delivery (WAL replay after a crash can reprocess an in-flight FlowFile), not exactly-once — so build <b>idempotency</b> downstream. Write S3 objects with <b>deterministic keys</b> (e.g. content hash or <code>partition/${uuid}</code> derived from source id) so a retried write overwrites rather than duplicates. Use <code>DetectDuplicate</code> (backed by a distributed map cache) on a business key to suppress reprocessed FlowFiles. Make the Kafka 'ready' signal idempotent (keyed, and Spark treats each partition-ready as a set-once marker via a transactional/merge write). The principle: NiFi + Kafka give you at-least-once plumbing; exactly-once is achieved by <b>idempotent sinks and dedup keys</b>, not by hoping the transport never retries.",
    stack: ["NiFi cluster", "S3", "Kafka", "Spark"]
  },
  {
    topic: "nifi",
    level: "advanced",
    title: "NiFi vs Kafka vs Airflow for a new real-time+batch platform",
    problem: "A team is greenfielding a platform: ingest from 200 heterogeneous sources (SFTP, MQTT, REST, DBs), buffer a durable event stream, and run nightly Spark/dbt aggregates with dependencies and backfills. A stakeholder proposes doing it all in one tool. Argue the right decomposition.",
    solution: "No single tool fits all three jobs; force-fitting one creates a fragile monolith. Use each for its strength:<ul><li><b>NiFi/MiNiFi</b> — the <i>ingestion and mediation</i> layer: connect to 200 messy sources, route/transform/validate with lineage, in-flight (transient) data.</li><li><b>Kafka</b> — the <i>durable, replicated event backbone</i>: replayable log, decouples producers from consumers, the streaming source of truth.</li><li><b>Airflow</b> — <i>batch orchestration</i>: schedule nightly Spark/dbt DAGs with dependencies, retries, and backfills.</li></ul>Wiring: MiNiFi/NiFi ingest &rarr; publish to Kafka &rarr; stream consumers + NiFi land partitions to S3/HDFS &rarr; NiFi (or an S3 event) signals Airflow to run the compute. NiFi does <b>move &amp; shape</b>, Kafka does <b>durable transport</b>, Airflow does <b>schedule &amp; depend</b> — anti-pattern is using NiFi as a scheduler, Kafka as a database, or Airflow to move raw bytes.",
    stack: ["NiFi", "MiNiFi", "Kafka", "Airflow", "Spark", "dbt", "S3/HDFS"]
  }
);
