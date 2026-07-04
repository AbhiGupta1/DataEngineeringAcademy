window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "kafka",
    level: "beginner",
    title: "Keeping a customer's events in order",
    problem: "Your <code>orders</code> topic has 12 partitions. Product complains that for some customers the <b>order-created</b> event is processed <i>after</i> the <b>order-cancelled</b> event, corrupting state. Today the producer sends with no key (round-robin). What is the root cause and the fix?",
    solution: "Kafka only guarantees ordering <b>within a partition</b>, not across a topic. With no key, a customer's two events land on different partitions consumed by different threads, so relative order is lost. <b>Fix: key each record by <code>customer_id</code></b> so all of one customer's events hash to the same partition (<code>murmur2(key) % 12</code>) and are read in offset order. Different customers still spread across partitions, so you keep parallelism. Gotcha: if you later add partitions, existing keys remap and in-flight ordering can briefly break.",
    stack: ["Kafka"]
  },
  {
    topic: "kafka",
    level: "beginner",
    title: "Choosing acks for a payments producer",
    problem: "A payments service produces to Kafka. Leadership says <b>zero tolerance for silently lost payments</b>, even if a broker crashes mid-write. The dev set <code>acks=1</code> for speed. Is that safe, and what should it be?",
    solution: "<code>acks=1</code> acknowledges as soon as the <b>leader</b> writes — but if the leader crashes before followers replicate, that record is gone. For no-loss you need <b><code>acks=all</code></b> combined with <b><code>min.insync.replicas=2</code></b> and replication factor 3, so a write is only committed once at least 2 replicas hold it. This survives a single broker failure with zero loss. The tradeoff is slightly higher latency per produce; for money that is the correct trade.",
    stack: ["Kafka"]
  },
  {
    topic: "kafka",
    level: "beginner",
    title: "Idle consumers in a group",
    problem: "You run a consumer group with 8 consumer instances against a topic with <b>4 partitions</b>. You scaled to 8 hoping to double throughput, but 4 instances show zero traffic and lag is unchanged. Why, and what do you do?",
    solution: "Within a group, each partition is assigned to <b>exactly one</b> consumer, so with 4 partitions only 4 consumers can be active — the other 4 sit idle by design. Adding consumers past the partition count buys nothing. <b>Fix: increase partitions</b> (e.g. to 8 or 16, over-provisioning for future scale) so the extra consumers get work, or accept 4 as the ceiling. Note partition count is the hard upper bound on a group's parallelism, so choose it generously up front.",
    stack: ["Kafka"]
  },
  {
    topic: "kafka",
    level: "beginner",
    title: "At-least-once vs at-most-once commit order",
    problem: "A consumer does: <code>commitSync()</code> then <code>process(record)</code>. During an incident, records were <b>skipped</b> whenever a consumer crashed between the two calls. What delivery semantic did this produce, and how do you change it?",
    solution: "Committing the offset <b>before</b> processing is <b>at-most-once</b>: if the consumer dies after commit but before processing, the record is never reprocessed and is effectively lost. Swap the order — <b>process first, then commit</b> — to get <b>at-least-once</b> (never lose, may duplicate). For most pipelines duplicates are cheaper to handle than loss. If duplicates are unacceptable, layer idempotent writes or exactly-once on top; but never commit before doing the work.",
    stack: ["Kafka"]
  },
  {
    topic: "kafka",
    level: "beginner",
    title: "A compacted topic for latest-state",
    problem: "You publish a <code>user-profile</code> topic where each message is the full current profile keyed by <code>user_id</code>. With default 7-day time retention, updates older than a week vanish, and a new consumer bootstrapping from earliest can't rebuild every user's state. What retention setting fixes this?",
    solution: "Use <b><code>cleanup.policy=compact</code></b> instead of time-based deletion. Log compaction guarantees Kafka keeps <b>at least the latest value per key</b>, garbage-collecting superseded values, so every active user's most recent profile survives indefinitely. A fresh consumer replaying from earliest reconstructs the complete latest-state table. This is the standard pattern for changelog/CDC and Kafka Streams state topics. Gotcha: deletes need <b>tombstones</b> (null value) to actually drop a key.",
    stack: ["Kafka"]
  },
  {
    topic: "kafka",
    level: "beginner",
    title: "Reading consumer lag",
    problem: "An on-call alert fires: 'orders pipeline behind.' You run <code>kafka-consumer-groups.sh --describe</code> and see LOG-END-OFFSET=1,050,000 and CURRENT-OFFSET=900,000 for a partition. What does this mean, and is it getting better or worse?",
    solution: "<b>Lag = LOG-END-OFFSET − CURRENT-OFFSET = 150,000</b> uncommitted records on that partition — the consumer trails the producer by that many messages. A single snapshot only tells you the gap now; run <code>--describe</code> repeatedly (or watch Prometheus/Burrow) to see if lag is <b>rising</b> (consumers losing) or <b>falling</b> (catching up). Rising lag under steady load means you need more consumers (up to partition count), faster processing, or a downstream that isn't the bottleneck.",
    stack: ["Kafka", "Prometheus"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "kafka",
    level: "intermediate",
    title: "Real-time clickstream analytics",
    problem: "A retail site emits millions of clicks/sec and needs sub-minute funnels plus live recommendations. Sessions must stay ordered, and the pipeline must survive consumer restarts without double-counting sessions badly. How do you build it?",
    solution: "Web servers produce click events to a <code>clicks</code> topic keyed by <code>session_id</code> (ordering per session, parallelism across sessions). <b>Spark Structured Streaming</b> consumes with <code>startingOffsets=latest</code>, does event-time windowed funnel aggregations with watermarks, and writes rollups to a serving store; a <b>Kafka Streams</b> job maintains a compacted user-profile topic for recommendations. <code>acks=all</code> + RF3 give durability; checkpointed offsets make restarts idempotent at the batch boundary. Drive Spark executor autoscaling off consumer lag rather than CPU.",
    stack: ["Kafka", "Spark Structured Streaming", "Kafka Streams", "Grafana"]
  },
  {
    topic: "kafka",
    level: "intermediate",
    title: "CDC from Postgres to the lake",
    problem: "Mirror an operational Postgres DB into the lake in near real time, replacing a brittle nightly batch. You must capture updates and deletes (not just inserts) and let a fresh consumer rebuild current table state. Design it.",
    solution: "A <b>Debezium</b> source connector on <b>Kafka Connect</b> tails the Postgres WAL and emits row-level change events (with before/after images and op type) to one topic per table. Set those topics <b><code>cleanup.policy=compact</code></b> keyed by primary key so latest-state is always reconstructable; deletes become tombstones. An <b>S3/Snowflake sink</b> lands Avro governed by <b>Schema Registry</b>. Debezium's exactly-once offset tracking against the WAL prevents gaps and duplicates. Gotcha: watch replication-slot lag on Postgres — a stalled connector pins WAL and can fill the primary's disk.",
    stack: ["Postgres", "Debezium", "Kafka Connect", "Schema Registry", "Snowflake"]
  },
  {
    topic: "kafka",
    level: "intermediate",
    title: "Event-driven microservices with replayable audit log",
    problem: "Split a monolithic order pipeline so Payment, Shipping, and Notification scale and fail independently, and so a new analytics team can join months later and see full history. Two teams argue: REST calls between services vs Kafka. Which and why?",
    solution: "Publish <code>order-created</code> events keyed by <code>order_id</code> to a topic; Payment, Shipping, Notification are <b>separate consumer groups</b>, each receiving the <b>full independent copy</b> of the stream and scaling to the partition count. This beats synchronous REST because producers don't block on slow/downed consumers and the log itself is a <b>replayable audit trail</b> — the analytics group attaches later and consumes from <code>earliest</code>. Use transactions for exactly-once where a service both consumes and produces. Tradeoff: eventual consistency and the need for idempotent handlers.",
    stack: ["Kafka", "Kafka Streams", "Microservices"]
  },
  {
    topic: "kafka",
    level: "intermediate",
    title: "IoT ingestion with backpressure smoothing",
    problem: "Bursty IoT telemetry (10x spikes at the top of every hour) overwhelms a Flink anomaly detector that can only sustain the average rate. You could add Flink capacity for peak, but it sits idle otherwise. Cheaper design?",
    solution: "Let Kafka's durable log be the shock absorber. Devices produce to a <code>telemetry</code> topic keyed by <code>device_id</code> with <code>compression.type=snappy</code> and <code>linger.ms</code> batching. <b>Flink</b> consumes at its steady sustainable rate doing windowed anomaly detection to an <code>alerts</code> topic; the burst simply accumulates as bounded lag that drains between spikes — no need to provision Flink for peak. Size retention so a multi-hour outage is still replayable. Consumer lag is your autoscaling/backpressure signal. Gotcha: ensure retention.bytes can hold the worst-case burst backlog.",
    stack: ["Kafka", "Apache Flink", "MQTT/IoT"]
  },
  {
    topic: "kafka",
    level: "intermediate",
    title: "Streaming enrichment: join clicks to a dimension",
    problem: "You must enrich a high-volume <code>clicks</code> stream with slowly-changing <code>product</code> attributes. The product table lives in Postgres and changes a few hundred times a day. Doing a per-event lookup to Postgres melts the DB. How do you join at stream scale?",
    solution: "Turn the dimension into a stream: use <b>Debezium</b> CDC to publish <code>products</code> changes into a <b>compacted</b> Kafka topic (latest attributes per product_id). In <b>Kafka Streams</b> (or Flink), materialize that compacted topic as a <b><code>KTable</code></b> and do a <b>stream-table join</b> — each click enriches from the local RocksDB-backed table with no external call. Co-partition by joining key (same partition count, same key) or the join fails silently. This replaces N DB lookups with local state, and the KTable stays current as products change.",
    stack: ["Kafka", "Debezium", "Kafka Streams", "Postgres"]
  },
  {
    topic: "kafka",
    level: "intermediate",
    title: "Safe schema evolution with a registry",
    problem: "A producer team wants to add a new <code>currency</code> field to the <code>payments</code> Avro schema. Downstream, an older Flink job and a Snowflake sink still run the previous schema. Deploy the producer change without breaking consumers — how, and what compatibility mode?",
    solution: "Register schemas in <b>Schema Registry</b> and set <b><code>BACKWARD</code> compatibility</b> (default) on the subject: new schemas must be readable by consumers using the previous schema, which is satisfied by adding an <b>optional field with a default</b>. Old consumers ignore the new field; new consumers get the default when reading old records. Never make the field required with no default — that's a breaking change the registry will reject. Roll producers only after the schema is registered. For fields you'll later remove, plan <code>FULL</code> compatibility instead.",
    stack: ["Kafka", "Schema Registry", "Apache Flink", "Snowflake"]
  },
  {
    topic: "kafka",
    level: "intermediate",
    title: "Loading Kafka into Snowflake: connector vs Snowpipe Streaming",
    problem: "You need <code>events</code> in Snowflake for analytics with <1 minute latency and predictable cost at ~50k msgs/sec. The team debates the classic Kafka Connect Snowflake sink (files via internal stage) vs the newer Snowpipe Streaming path. Which, and what's the tradeoff?",
    solution: "For low latency and lower cost at steady high throughput, use the <b>Kafka Connect Snowflake sink in Snowpipe Streaming mode</b>: it writes rows directly through the streaming ingest API (sub-minute, row-level, cheaper than per-file Snowpipe auto-ingest which bills per file and adds staging latency). Keep <b>Schema Registry</b> so the connector maps Avro to typed columns rather than dumping a VARIANT blob. Set exactly-once via offset tracking so a connector restart doesn't double-load. Gotcha: cluster/partition the Snowflake table on event time or you'll pay for full scans downstream.",
    stack: ["Kafka", "Kafka Connect", "Snowflake", "Schema Registry"]
  },
  {
    topic: "kafka",
    level: "intermediate",
    title: "Deduplicating an at-least-once stream into HBase",
    problem: "A Flink job consumes an at-least-once <code>transactions</code> topic and writes to <b>HBase</b> for point lookups. After a Flink restart, replayed records create duplicate rows and inflate counts. You don't want full Kafka transactions across the sink. Cheaper way to make writes idempotent?",
    solution: "Exploit HBase's <b>row-key = version</b> model: make the <b>HBase row key the transaction_id</b> (or key+offset). A replayed record simply overwrites the same cell instead of appending, so at-least-once delivery becomes effectively exactly-once <i>at the sink</i> without distributed transactions — this is idempotent-write dedup. Keep Kafka keyed by <code>account_id</code> for per-account ordering into Flink. Contrast: if you needed exactly-once counts you'd instead use Flink's two-phase-commit sink or Kafka EOS; idempotent keys are far cheaper when the sink supports upsert-by-key.",
    stack: ["Kafka", "Apache Flink", "HBase"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "kafka",
    level: "advanced",
    title: "Diagnosing a lag spike that isn't a throughput problem",
    problem: "Consumer lag on <code>orders</code> climbs steadily every afternoon, but broker inbound rate is flat and CPU on consumers is low. Adding consumers didn't help. Meanwhile the consumer log shows repeated 'Attempt to heartbeat failed' and 'Revoking partitions'. Root cause and fix?",
    solution: "This isn't a capacity problem — it's a <b>rebalance storm</b>. Low CPU + rising lag + frequent revokes means processing occasionally exceeds <b><code>max.poll.interval.ms</code></b> (e.g. a slow downstream call inside the poll loop), so the coordinator evicts the consumer, triggers a rebalance, and everyone pauses. Adding consumers makes it worse (more churn). <b>Fix:</b> lower <code>max.poll.records</code>, move slow I/O off the poll thread or raise <code>max.poll.interval.ms</code>, switch to the <b>cooperative-sticky</b> assignor plus <b>static membership</b> (<code>group.instance.id</code>) so brief absences don't reassign partitions. Rebalances, not throughput, are eating the time.",
    stack: ["Kafka", "Prometheus"]
  },
  {
    topic: "kafka",
    level: "advanced",
    title: "Partition hot spot from key skew",
    problem: "A <code>events</code> topic keyed by <code>tenant_id</code> has 24 partitions, but one enterprise tenant produces 60% of traffic. That tenant's partition lags badly while 23 others idle; you can't just add consumers because ordering per tenant must hold. What do you do?",
    solution: "This is <b>key skew</b> — hashing by tenant pins a whale to one partition, so a single consumer bottlenecks and per-partition ordering can't be parallelized. Options, in order: (1) use a <b>composite key</b> <code>tenant_id + sub_key</code> (e.g. entity or bucketed id) for the whale so its load spreads while ordering is preserved <i>at the sub-key grain the business actually needs</i>; (2) a <b>custom partitioner</b> that fans the hot tenant across a dedicated subset of partitions; (3) isolate the whale on its own topic/cluster. The trap: don't just add partitions globally — that reshuffles all keys and doesn't fix the single-key hot spot.",
    stack: ["Kafka", "Apache Flink"]
  },
  {
    topic: "kafka",
    level: "advanced",
    title: "The cost of end-to-end exactly-once",
    problem: "A billing pipeline consumes Kafka, aggregates in Kafka Streams, and produces results back to Kafka feeding Snowflake. Finance demands no double-billing. Someone turned on <code>processing.guarantee=exactly_once_v2</code> and now p99 latency tripled. Is EOS the only option, and what's the tradeoff?",
    solution: "EOS_v2 makes the consume→process→produce cycle atomic via <b>transactions</b> (idempotent producer + transactional offset commits + <code>read_committed</code> consumers), but transactions add per-batch commit overhead and the <b>read_committed</b> reader only sees records past the last stable offset, so <code>commit.interval.ms</code> directly drives latency. Tune it up for throughput, down for latency. <b>Alternative:</b> run cheaper <b>at-least-once</b> and make the <i>final</i> sink idempotent — e.g. a <code>MERGE</code> in Snowflake keyed on a deterministic dedup id — moving the guarantee to the boundary that matters. Choose EOS when intermediate topics are themselves consumed by others; choose idempotent-sink when only the final store must be exact.",
    stack: ["Kafka", "Kafka Streams", "Snowflake"]
  },
  {
    topic: "kafka",
    level: "advanced",
    title: "Rebalance breaks strict ordering during deploy",
    problem: "Every rolling deploy of your consumer service briefly reorders events for some keys, corrupting a stateful downstream. The team uses at-least-once with the range assignor and commits after processing. Why does a deploy reorder, and how do you make deploys ordering-safe?",
    solution: "During a rebalance, a partition is revoked from consumer A (which may have <b>in-flight, uncommitted</b> records) and given to consumer B, which restarts from the last <b>committed</b> offset — so records A was mid-processing get reprocessed on B, possibly interleaved with A's slower commit path → observable reorder. <b>Fixes:</b> use the <b>cooperative-sticky assignor</b> so most partitions aren't moved at all; add <b>static membership</b> so a rolling restart doesn't reassign; ensure <code>onPartitionsRevoked</code> <b>flushes and commits</b> before releasing; and make the downstream idempotent/monotonic (e.g. reject stale offsets per key). Ordering-sensitive consumers must treat revoke as a transaction boundary, not an interrupt.",
    stack: ["Kafka"]
  },
  {
    topic: "kafka",
    level: "advanced",
    title: "Reprocessing a year of history without melting the sink",
    problem: "A bug corrupted a derived table; you must reprocess 12 months of a compacted+retained <code>orders</code> topic (2 TB) through Spark into Snowflake, while the <b>live</b> pipeline keeps running on the same topic. Naively resetting offsets to earliest saturates brokers and stalls the live consumers. Strategy?",
    solution: "Run the backfill as a <b>separate consumer group</b> so it never touches the live group's offsets, and isolate it: throttle with <code>max.partition.fetch.bytes</code>/quotas so replay reads don't starve live reads off shared brokers, and prefer reading from <b>follower/tiered-storage</b> replicas if available so cold historical fetches don't evict the page cache serving live traffic. In <b>Spark</b>, bound each micro-batch (<code>maxOffsetsPerTrigger</code>) and write to a <b>staging</b> Snowflake table, then atomically <code>SWAP</code>/MERGE into prod. This is the Kappa-style reprocess: same log, new consumer, controlled rate, blue/green cutover — never mutate live offsets.",
    stack: ["Kafka", "Spark Structured Streaming", "Snowflake"]
  },
  {
    topic: "kafka",
    level: "advanced",
    title: "Silent data loss from unclean leader election",
    problem: "After a datacenter blip, an audit finds a gap: some acknowledged <code>orders</code> records are missing downstream. Config: RF=3, but <code>acks=1</code> on the producer and <code>unclean.leader.election.enable=true</code>. Explain exactly how records vanished despite replication, and the correct hardening.",
    solution: "Two flaws compounded. <code>acks=1</code> means a record was acked once the <b>leader</b> wrote it, before followers replicated; if that leader then died, the record existed nowhere else. <b>Unclean leader election</b> then let an <b>out-of-sync</b> replica (missing those records) become leader, and Kafka <b>truncated</b> the newer data to match it — permanently losing acknowledged writes with no error. <b>Harden:</b> <code>acks=all</code> + <code>min.insync.replicas=2</code> so a write needs a durable quorum, and <b><code>unclean.leader.election.enable=false</code></b> so Kafka waits for an in-sync replica rather than trading correctness for availability. The lesson: durability is a <i>whole-path</i> property — one weak setting silently defeats RF3.",
    stack: ["Kafka"]
  }
);
