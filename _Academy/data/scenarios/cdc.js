window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "cdc",
    level: "beginner",
    title: "Sqoop misses deletes",
    problem: "Your team runs a nightly Sqoop job that pulls <code>WHERE updated_at &gt; last_run</code> from a MySQL <code>customers</code> table into the warehouse. A support agent notices that customers deleted in the source still appear in analytics forever. Why, and what class of tool fixes it?",
    solution: "A timestamp-based incremental pull only ever sees rows that <b>still exist</b> — a deleted row simply stops appearing in the query result, so the warehouse copy is never told to remove it. This is a fundamental limitation of <b>query-based CDC</b>. The fix is <b>log-based CDC</b> (Debezium tailing the MySQL binlog), which emits an explicit <code>op:'d'</code> event with the <code>before</code> image when a row is deleted. Downstream you then apply that delete via a MERGE. Query-based polling also misses intermediate updates between polls; log-based captures every committed change.",
    stack: ["Debezium", "MySQL", "Sqoop"]
  },
  {
    topic: "cdc",
    level: "beginner",
    title: "Pick the capture approach",
    problem: "You must stream changes from a Postgres OLTP database into Kafka. Three options are on the table: poll <code>updated_at</code> with the JDBC source connector, add triggers that write to an audit table, or use Debezium logical decoding. Latency and DB overhead both matter. Which do you choose and why?",
    solution: "Choose <b>log-based CDC with Debezium</b> (logical decoding from the WAL). It captures deletes, preserves ordering, has near-zero source overhead (the WAL is already written for durability), and delivers sub-second latency. <b>Query-based polling</b> is simple and DB-agnostic but misses deletes and intermediate values and adds query load. <b>Trigger-based</b> captures deletes but <b>doubles every write</b> and tightly couples to the schema, making it painful to maintain. Rule of thumb: use log-based whenever the DB exposes a log — Postgres does via <code>wal_level=logical</code>.",
    stack: ["Debezium", "PostgreSQL", "Kafka"]
  },
  {
    topic: "cdc",
    level: "beginner",
    title: "Read the envelope",
    problem: "A consumer receives this Debezium event value: <code>{op:'u', before:{id:7,status:'pending'}, after:{id:7,status:'shipped'}, source:{lsn:998,ts_ms:...}}</code>. A junior engineer asks what actually happened and which field to write to the warehouse. Explain.",
    solution: "This is an <b>update</b> (<code>op:'u'</code>) to the row with primary key <code>id=7</code>: its <code>status</code> went from <code>pending</code> to <code>shipped</code>. The <b>before</b> holds the prior row image and <b>after</b> holds the new state. For a current-state warehouse table you write the <b>after</b> image. The <b>source</b> block carries the ordering token (<code>lsn=998</code>) and commit time — keep the LSN so you can dedupe and order events per key. On a delete you would instead see <code>op:'d'</code>, a populated <code>before</code>, and <code>after:null</code>.",
    stack: ["Debezium", "Kafka"]
  },
  {
    topic: "cdc",
    level: "beginner",
    title: "MySQL binlog prerequisites",
    problem: "You deploy the Debezium MySQL connector and it fails at startup complaining it can't read row images. The DBA insists binary logging is 'on'. What three source-side settings must actually be in place?",
    solution: "Log-based CDC on MySQL needs: <ul><li><code>log_bin</code> enabled (binary logging on),</li><li><code>binlog_format=ROW</code> — this is the usual culprit; <code>STATEMENT</code> or <code>MIXED</code> logs the SQL text, not full before/after row images, so Debezium can't reconstruct changes,</li><li>a DB user with <code>REPLICATION SLAVE</code> and <code>REPLICATION CLIENT</code> privileges to read the binlog.</li></ul>Also set <code>binlog_row_image=FULL</code> so the <code>before</code> image is complete for updates/deletes. 'Binary logging on' alone isn't enough — the format must be ROW.",
    stack: ["Debezium", "MySQL", "Kafka Connect"]
  },
  {
    topic: "cdc",
    level: "beginner",
    title: "Snapshot then stream",
    problem: "A new Debezium connector on a 50-million-row table is started for the first time. The team expects only new changes but instead sees millions of events with <code>op:'r'</code> before any live changes appear. Is this a bug?",
    solution: "No — this is the <b>initial snapshot</b> phase working as designed. On first start the connector reads a consistent full copy of the selected tables, emitting each existing row as a <code>read</code> event (<code>op:'r'</code>) so consumers get current state, and it records the log position at snapshot start. Once the snapshot completes it switches to <b>streaming</b>, tailing the log from that position and emitting live <code>c/u/d</code> events. If you don't want the full backfill, use <code>snapshot.mode=schema_only</code> (or <code>never</code>) to start streaming from now; use <code>initial</code> when you need the existing data too.",
    stack: ["Debezium", "Kafka"]
  },
  {
    topic: "cdc",
    level: "beginner",
    title: "Flatten for a JDBC sink",
    problem: "You wire a Debezium topic straight into a JDBC sink connector and it errors because the record has nested <code>before</code>/<code>after</code>/<code>source</code> structs instead of flat columns. What's the standard fix?",
    solution: "Apply the <b>ExtractNewRecordState</b> single-message transform (the 'unwrap' SMT). It collapses the envelope down to the flat <code>after</code> row that sinks expect, and can add selected metadata as columns (<code>op</code>, <code>source.ts_ms</code>, <code>source.lsn</code>). Set <code>delete.handling.mode=rewrite</code> so deletes become a soft-delete flag column rather than being dropped, and <code>drop.tombstones=false</code> to keep tombstones flowing to compacted topics. Nearly every JDBC or warehouse sink needs this SMT because they consume flat rows, not nested change envelopes.",
    stack: ["Debezium", "Kafka Connect", "JDBC Sink"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "cdc",
    level: "intermediate",
    title: "Retire the nightly Sqoop-to-Snowflake job",
    problem: "A 3-hour nightly Sqoop import overloads the OLTP MySQL, leaves analysts a full day stale, and never propagates deletes. You must replace it with sub-minute freshness and negligible source load. Design the pipeline.",
    solution: "Replace batch with <b>log-based CDC</b>. Enable <code>binlog_format=ROW</code> on MySQL and deploy the <b>Debezium MySQL connector</b> on Kafka Connect (initial snapshot → streaming), serializing with <b>Avro + Schema Registry</b> and the <code>ExtractNewRecordState</code> SMT. Land events via the <b>Snowflake Kafka Connector</b> (or Snowpipe Streaming) into a raw landing table, then a <b>Stream + Task</b> runs a <code>MERGE</code> keyed on PK to maintain current-state tables. Result: sub-minute freshness, near-zero OLTP load, and deletes captured via <code>op='d'</code>. The 3-hour window disappears; the snapshot backfills history once.",
    stack: ["Debezium", "Kafka Connect", "Schema Registry", "Snowflake", "Snowpipe Streaming"]
  },
  {
    topic: "cdc",
    level: "intermediate",
    title: "Reliable domain events via the outbox",
    problem: "An order microservice must publish an <code>OrderPlaced</code> event to Kafka whenever it saves an order. It currently does <code>save(order)</code> then <code>kafka.send(event)</code>, but sometimes the DB commits and the Kafka send fails (or vice versa), leaving downstream services inconsistent. Fix it without a distributed transaction.",
    solution: "This is the <b>dual-write problem</b>. Introduce an <b>outbox table</b> and, in the <b>same local DB transaction</b> as the order, INSERT both the order row and an outbox row (<code>aggregate_type='Order'</code>, <code>aggregate_id=orderId</code>, <code>type='OrderPlaced'</code>, <code>payload=json</code>). Run Debezium on that DB with the <b>EventRouter SMT</b>, which routes each outbox row to the <code>Order</code> topic keyed by <code>aggregate_id</code>. The event is now published <b>if and only if</b> the order transaction commits — atomic messaging, no 2PC, no lost or phantom events. Prune the outbox table with a retention job.",
    stack: ["Debezium", "EventRouter SMT", "Kafka", "PostgreSQL", "Microservices"]
  },
  {
    topic: "cdc",
    level: "intermediate",
    title: "Millisecond cache invalidation",
    problem: "A product page served from Redis shows stale prices for up to 5 minutes after an update in Postgres because the cache uses a 5-minute TTL. Marketing wants price changes visible immediately. How do you eliminate the stale window without hammering the DB?",
    solution: "Drive <b>cache invalidation from CDC</b> instead of a TTL. Deploy the Debezium Postgres connector (<code>wal_level=logical</code>) on the <code>products</code> table. A lightweight consumer (Kafka Streams or a small service) reacts to <code>u</code>/<code>d</code> events and evicts or refreshes the Redis key <code>product:{id}</code> using the <code>after</code> values. The cache now reflects the DB within milliseconds of commit, deletes are handled via <code>op='d'</code>, and you avoid blanket-TTL cache churn. Keep a long safety TTL as a backstop in case the consumer lags, but correctness no longer depends on it.",
    stack: ["Debezium", "PostgreSQL", "Kafka", "Redis", "Kafka Streams"]
  },
  {
    topic: "cdc",
    level: "intermediate",
    title: "Backfill a new table without stopping",
    problem: "A running Debezium connector already streams 12 tables. Product asks you to add a 13th, 80-million-row table to the same connector. The old blocking snapshot would pause streaming for all tables while it copies 80M rows. How do you add it with minimal disruption?",
    solution: "Use an <b>incremental snapshot</b>. Add the table to <code>table.include.list</code> and send a snapshot <b>signal</b> (via the signaling table or Kafka signal topic). Debezium snapshots the new table in <b>watermark-bounded chunks that interleave with live streaming</b> — the other 12 tables keep flowing and the new table's live changes are not blocked. It's <b>resumable</b>, so a connector restart mid-backfill picks up where it left off rather than restarting the 80M-row copy. This is the modern default over the legacy blocking snapshot precisely because it decouples backfill from streaming latency.",
    stack: ["Debezium", "Kafka Connect", "PostgreSQL"]
  },
  {
    topic: "cdc",
    level: "intermediate",
    title: "Additive schema change, zero downtime",
    problem: "The app team will add a nullable <code>loyalty_tier</code> column to <code>customers</code> next release. You use Avro + Schema Registry and a Spark sink. What compatibility mode and sink behavior prevent this from breaking the pipeline — and what would break it?",
    solution: "Register schemas with <b>BACKWARD compatibility</b> (Debezium's default) and make the added column <b>nullable / defaulted</b>. Adding an optional field is backward-compatible: consumers built on the old schema keep deserializing, and Debezium starts emitting the new field once the DDL is seen. Configure the sink to <b>auto-evolve</b> (add the new column) so warehouse rows gain <code>loyalty_tier</code>. What breaks things: adding a <b>NOT NULL column with no default</b>, <b>renaming</b>, or <b>retyping incompatibly</b> — those violate backward compatibility and the registry rejects them or consumers fail. Coordinate destructive changes as multi-step expand/contract migrations.",
    stack: ["Debezium", "Schema Registry", "Avro", "Spark"]
  },
  {
    topic: "cdc",
    level: "intermediate",
    title: "Route by database, not one topic per table",
    problem: "Downstream analytics wants all CDC for a given service landed in a single Kafka topic partitioned by table, rather than the default one-topic-per-table (<code>server.schema.table</code>). But you must still preserve per-row ordering for correct upserts. How do you configure this safely?",
    solution: "Use a <b>topic-routing SMT</b> (<code>RegexRouter</code> / <code>ByLogicalTableRouter</code>) to remap many table topics into one, but you must keep the <b>message key = primary key</b> so all changes for a given row hash to the <b>same partition</b> and stay ordered. Ordering in Kafka is only guaranteed <b>per partition</b>, so if you re-key or let the key go null you lose per-row ordering and upserts can apply an older change after a newer one. Include the source table name in the key or as a field so the consumer can disambiguate. Do not merge tables with overlapping PK values into one keyspace without prefixing the key.",
    stack: ["Debezium", "Kafka", "Kafka Connect"]
  },
  {
    topic: "cdc",
    level: "intermediate",
    title: "MERGE the stream into Delta Lake",
    problem: "You consume a Debezium <code>customers</code> topic with Spark Structured Streaming and want a current-state Delta table. Naively you <code>append</code> every event, but the table now has multiple rows per customer and deleted customers still show. How should each micro-batch write?",
    solution: "Don't append — <b>MERGE per micro-batch</b> via <code>foreachBatch</code>. Within the batch, <b>dedupe by PK keeping the row with the max LSN</b> (a duplicate or reordered event must not overwrite a newer value), then <code>MERGE INTO customers USING changes ON pk</code>: <code>WHEN MATCHED AND op='d' THEN DELETE</code>, else <code>UPDATE SET *</code>, and <code>WHEN NOT MATCHED AND op&lt;&gt;'d' THEN INSERT *</code>. On Databricks, <b>DLT <code>APPLY CHANGES INTO</code></b> does this declaratively with <code>SEQUENCE BY</code> the LSN and <code>APPLY AS DELETE WHEN op='d'</code>. Ordering by LSN per key is what makes an at-least-once stream safe to collapse.",
    stack: ["Debezium", "Spark", "Delta Lake", "Kafka"]
  },
  {
    topic: "cdc",
    level: "intermediate",
    title: "Real-time fraud join in Flink",
    problem: "Fraud scoring must join live transactions against current account state — both in Postgres — with second-level freshness. A nightly batch join is far too slow and always uses stale account balances. Design a streaming pipeline.",
    solution: "Capture both tables with Debezium (Postgres logical decoding) into Kafka topics keyed by PK. Consume in <b>Flink SQL</b> using <code>format='debezium-json'</code>, which materializes each CDC stream as an <b>upserting dynamic table</b>. Use a <b>temporal (versioned) join</b> so each transaction joins the account state <b>as of its own time</b>, compute windowed features, and score. Sink alerts to a Kafka topic and the enriched stream to <b>Iceberg</b> for historical analysis. CDC provides fresh, ordered, delete-aware inputs so the account side of the join always reflects committed state, not a nightly snapshot.",
    stack: ["Debezium", "Kafka", "Apache Flink", "Apache Iceberg", "PostgreSQL"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "cdc",
    level: "advanced",
    title: "Replication slot is eating the disk",
    problem: "PagerDuty fires: the primary Postgres is at 92% disk and climbing. <code>pg_wal</code> has ballooned to hundreds of GB. Nothing changed in write volume. A Debezium connector for a low-traffic reporting DB was restarted yesterday and has been in a crash loop. What's the mechanism and how do you resolve it now and prevent recurrence?",
    solution: "A Debezium <b>logical replication slot retains WAL</b> from its <code>restart_lsn</code> until it confirms consumption. A stopped, slow, or crash-looping connector stops advancing the slot, so Postgres <b>cannot recycle WAL</b> and disk grows unbounded — independent of write rate. <b>Now:</b> get the connector consuming again (fix the crash cause) so the slot advances; if the connector is truly dead, <code>SELECT pg_drop_replication_slot()</code> on the orphaned slot to release WAL immediately (you lose its position — you'll re-snapshot). <b>Prevent:</b> alert on <code>pg_replication_slots</code> lag and <code>max_slot_wal_keep_size</code>, use <code>heartbeat.interval.ms</code> so low-traffic DBs still advance the LSN, and never leave inactive slots from decommissioned connectors.",
    stack: ["Debezium", "PostgreSQL", "Kafka Connect"]
  },
  {
    topic: "cdc",
    level: "advanced",
    title: "Duplicates resurrect a deleted row",
    problem: "After a Kafka Connect worker crash, the warehouse shows a customer that was definitely deleted last week. Investigation shows the delete event was applied, then an older update for the same PK re-inserted the row. Root-cause it and make the sink correct.",
    solution: "Debezium is <b>at-least-once</b>: after a crash it re-reads events whose offsets weren't flushed, so a stale <code>op:'u'</code> for that PK was replayed <b>after</b> the newer <code>op:'d'</code> had already been applied. The bug is a sink that applies events in <b>arrival order</b> rather than <b>log order</b>. Fix: within each key, <b>order by the LSN/SCN/binlog offset and keep only the highest</b>, then MERGE. A monotonic log position makes 'upsert-keep-highest, delete-on-highest-is-delete' idempotent — a replayed older event is discarded because a newer position already won. Also enable <code>exactly.once.support</code> on the connector if supported, but the idempotent MERGE is the durable fix.",
    stack: ["Debezium", "Kafka Connect", "Snowflake"]
  },
  {
    topic: "cdc",
    level: "advanced",
    title: "Cross-table transactional ordering",
    problem: "An outbox-driven pipeline emits <code>OrderPlaced</code> and <code>PaymentAuthorized</code> to two topics. A downstream consumer occasionally processes <code>PaymentAuthorized</code> before the <code>OrderPlaced</code> it belongs to, even though the source committed them in one transaction. Debezium 'preserves ordering' — why does this happen and how do you fix it?",
    solution: "Debezium guarantees ordering <b>per Kafka partition</b> only. With the PK as key, changes for one row stay ordered, but two different tables/topics/partitions are <b>independent</b> — there is <b>no global order</b> across them, so a two-topic pair from one source transaction can be observed out of order. Fixes: (1) enable <b>transaction metadata</b> (<code>provide.transaction.metadata=true</code>), which emits a transaction topic with BEGIN/END markers and per-event <code>txId</code>+total-order, and have the consumer buffer and reorder by transaction; or (2) collapse the related events into a <b>single aggregate outbox event</b> keyed on the aggregate so they share a partition and stay ordered. Don't assume cross-topic order.",
    stack: ["Debezium", "Kafka", "Microservices"]
  },
  {
    topic: "cdc",
    level: "advanced",
    title: "Hot partition from a skewed key",
    problem: "One Kafka partition on the <code>orders</code> CDC topic lags 20 minutes while others are near-real-time. The topic is keyed by <code>tenant_id</code> for tenant-scoped ordering, and one whale tenant generates 70% of writes. Consumers can't keep up on that partition. What's the tradeoff and how do you fix it?",
    solution: "This is <b>key skew</b>: keying by <code>tenant_id</code> forces all of a mega-tenant's changes onto one partition, and a single consumer thread can't drain it, so that partition hot-spots while others idle. The tension is <b>ordering scope vs parallelism</b>: broader keys give stronger ordering but less parallelism. Fixes: key by the finer-grained <b>primary key</b> instead (you only need per-<i>row</i> ordering for upserts, not per-tenant), which spreads the whale across all partitions. If you genuinely need per-tenant order, <b>salt</b> the whale's key into sub-partitions and reconcile downstream, or give it a dedicated topic. Also raise sink parallelism and batch size. Re-keying is usually the right call because MERGE correctness only requires per-PK order.",
    stack: ["Debezium", "Kafka", "Spark"]
  },
  {
    topic: "cdc",
    level: "advanced",
    title: "Exactly-once into an Iceberg lakehouse",
    problem: "Finance requires the Iceberg <code>ledger</code> table to never double-count a transaction, even across connector crashes, worker rebalances, and Spark job retries. 'At-least-once + idempotent MERGE' is the usual answer, but a naive MERGE that re-reads the same Kafka offsets on retry can apply a batch twice if the commit isn't atomic. How do you get end-to-end exactly-once?",
    solution: "Idempotency alone isn't enough if a batch's <b>MERGE and its offset commit aren't atomic</b> — a retry after MERGE-but-before-offset-commit double-applies inserts (updates are naturally idempotent, but inserts/appends aren't). Combine: (1) <b>deterministic dedup key</b> — carry the source <code>txId</code>+PK+LSN and MERGE on it so re-applying is a no-op for updates and deletes; (2) make the write <b>transactionally tied to offsets</b> — Structured Streaming's checkpoint commits the Iceberg snapshot and the source offsets together in one atomic step (<code>foreachBatch</code> with an <b>idempotent MERGE keyed on the log position</b>, never a blind <code>INSERT</code>); (3) optionally enable Connect <b>exactly-once source</b> to remove producer-side duplicates upstream. The lakehouse MERGE keyed on (PK, max LSN) plus atomic checkpointing gives effectively-exactly-once; a plain append does not.",
    stack: ["Debezium", "Kafka", "Spark", "Apache Iceberg"]
  },
  {
    topic: "cdc",
    level: "advanced",
    title: "Snapshot backpressure on the OLTP primary",
    problem: "You start an initial snapshot on a 2-billion-row Oracle table via Debezium (LogMiner). Within minutes the OLTP primary's query latency doubles, long-running-query alarms fire, and ORA snapshot-too-old errors appear. Streaming hasn't even started. Diagnose and design a safe backfill.",
    solution: "A single <b>blocking initial snapshot</b> holds a long read-consistent query over 2B rows, generating heavy read I/O and forcing Oracle to keep <b>undo</b> for the snapshot's read consistency — causing <code>snapshot too old</code> and contending with OLTP. Don't snapshot the whole table in one shot. Instead: use an <b>incremental snapshot</b> (watermark-bounded chunks) so it runs in small resumable windows that interleave with streaming and don't hold one giant consistent read; tune <code>incremental.snapshot.chunk.size</code> down and pace it; or snapshot from a <b>read replica / standby</b> and stream from the primary's redo. Ensure adequate <code>UNDO_RETENTION</code>. For truly huge tables, seed the target from an existing dump and start Debezium in <code>schema_only</code> so it only streams from now, avoiding the re-read entirely.",
    stack: ["Debezium", "Oracle", "Kafka Connect"]
  }
);
