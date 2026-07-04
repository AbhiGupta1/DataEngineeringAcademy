window.TOPICS = window.TOPICS || [];
window.TOPICS.push({
  id: "kafka",
  name: "Apache Kafka",
  icon: "🪵",
  color: "#231F20",
  tagline: "Distributed, replicated commit log for high-throughput real-time event streaming.",
  sections: [
    {
      title: "What Kafka Is",
      body: "Apache Kafka is a <b>distributed event-streaming platform</b> — at heart a <b>replicated, append-only commit log</b>. Producers append records, consumers read at their own pace, and records persist on disk for a retention window <b>regardless of consumption</b>. It decouples data producers from consumers and acts as the central buffer of a data platform, routinely handling 100k+ msgs/sec at low latency."
    },
    {
      title: "Topics, Partitions & Offsets",
      body: "A <b>topic</b> is a named feed of records. Each topic is split into <b>partitions</b> — ordered, immutable, append-only logs and the unit of parallelism. Every record gets a unique, sequential <b>offset</b> within its partition. Consumers track position by committing offsets, which enables resume and <b>replay</b> from any point.<br>Ordering is guaranteed <b>only within a partition</b> — use a message key to keep related events together."
    },
    {
      title: "Producers",
      body: "Clients that publish records to topics. The producer picks the target partition (key hash by default: <code>murmur2(key) % partitions</code>; round-robin/sticky if no key). Key tunables: <code>acks</code> (durability), <code>enable.idempotence</code> (no duplicates on retry), <code>batch.size</code>/<code>linger.ms</code> (batching for throughput), and <code>compression.type</code> (snappy/lz4/zstd).",
      code: {
        lang: "java",
        src: "props.put(\"acks\", \"all\");\nprops.put(\"enable.idempotence\", \"true\");\nprops.put(\"linger.ms\", \"10\");\nprops.put(\"compression.type\", \"snappy\");\n\nProducerRecord<String,String> r =\n  new ProducerRecord<>(\"orders\", \"user-\"+id, event); // key = per-user order\nproducer.send(r, (meta, ex) -> {\n  if (ex == null) System.out.printf(\"p=%d off=%d%n\", meta.partition(), meta.offset());\n});"
      }
    },
    {
      title: "Consumers & Consumer Groups",
      body: "Consumers <b>pull</b> records and track their offset. A <b>consumer group</b> shares a <code>group.id</code>; Kafka assigns each partition to <b>exactly one</b> consumer in the group → parallel, load-balanced consumption. If consumers outnumber partitions, the extras sit idle. Different groups each receive a <b>full independent copy</b> of the stream.",
      code: {
        lang: "java",
        src: "props.put(\"group.id\", \"order-processors\");\nprops.put(\"enable.auto.commit\", \"false\");   // manual → at-least-once\nprops.put(\"auto.offset.reset\", \"earliest\");\n\nconsumer.subscribe(List.of(\"orders\"));\nwhile (true) {\n  var records = consumer.poll(Duration.ofMillis(200));\n  for (var rec : records) process(rec.value()); // work FIRST\n  consumer.commitSync();                          // THEN commit\n}"
      }
    },
    {
      title: "Brokers, Replication & ISR",
      body: "A <b>broker</b> is a Kafka server storing partition logs; a cluster is many brokers. Each partition has one <b>leader</b> (all reads/writes) and N <b>followers</b> that replicate it. The <b>ISR</b> (In-Sync Replicas) are followers fully caught up with the leader — only ISR members can be promoted to leader on failure. Durability = <code>acks=all</code> + <code>min.insync.replicas&gt;=2</code> + replication factor 3."
    },
    {
      title: "Delivery Semantics",
      body: "<ul><li><b>At-most-once</b>: commit offset before processing → may lose, never duplicate.</li><li><b>At-least-once</b> (default): commit after processing → never lose, may duplicate.</li><li><b>Exactly-once</b>: idempotent producer + transactions (<code>transactional.id</code>) + consumer <code>isolation.level=read_committed</code>. Kafka Streams: <code>processing.guarantee=exactly_once_v2</code>.</li></ul>"
    },
    {
      title: "Retention & Log Compaction",
      body: "Kafka retains records by time (<code>retention.ms</code>, default 7d) or size (<code>retention.bytes</code>), <b>independent of consumption</b> — this is what makes replay possible. With <code>cleanup.policy=compact</code>, Kafka keeps at least the <b>latest value per key</b>, garbage-collecting older values — ideal for changelog/CDC topics and Streams state stores.",
      code: {
        lang: "bash",
        src: "# 8-hour retention SLA\nkafka-topics.sh --alter --bootstrap-server localhost:9092 \\\n  --topic mytopic --config retention.ms=28800000\n\n# turn a topic into a compacted latest-state table\nkafka-topics.sh --alter --bootstrap-server localhost:9092 \\\n  --topic user-state --config cleanup.policy=compact"
      }
    },
    {
      title: "ZooKeeper vs KRaft",
      body: "Legacy Kafka used <b>ZooKeeper</b> for broker membership, controller/leader election, config and metadata (older versions stored consumer offsets there too). Since Kafka 2.8 (preview) / 3.3+ (production), <b>KRaft</b> replaces it with a built-in <b>Raft</b> controller quorum — no external ZooKeeper. ZooKeeper is removed entirely in Kafka 4.0."
    },
    {
      title: "Rebalancing & Partitioning Strategy",
      body: "When consumers join/leave a group, the <b>group coordinator</b> triggers a <b>rebalance</b> to reassign partitions. Frequent rebalances usually mean GC pauses or slow processing exceeding <code>max.poll.interval.ms</code>. Use the <b>cooperative-sticky</b> assignor or static membership to reduce churn.<br>Partition count bounds max consumer parallelism — over-provision. Adding partitions later <b>breaks key→partition mapping</b> for existing keys."
    },
    {
      title: "Ecosystem: Connect, Streams, Schema Registry",
      body: "<ul><li><b>Kafka Connect</b> — config-driven source/sink connectors (JDBC, S3, Elasticsearch, Debezium CDC) to move data in/out without code.</li><li><b>Kafka Streams</b> — Java library for stateful processing (map/filter/join/aggregate/window) with local RocksDB state backed by changelog topics; exactly-once capable.</li><li><b>Schema Registry</b> — central Avro/Protobuf/JSON schema store with compatibility enforcement for safe evolution.</li></ul>"
    },
    {
      title: "Throughput, Latency & Monitoring Lag",
      body: "High throughput comes from sequential disk I/O + page cache, <b>zero-copy</b> (<code>sendfile</code>), batching + compression, and partition-level parallelism. The key health metric is <b>consumer lag</b> = LOG-END-OFFSET − CURRENT-OFFSET; rising lag means consumers can't keep up. Monitor via JMX, Burrow, or Prometheus + Grafana.",
      code: {
        lang: "bash",
        src: "kafka-consumer-groups.sh --bootstrap-server localhost:9092 \\\n  --describe --group my_consumer_group\n# TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG ..."
      }
    }
  ],
  flashcards: [
    { front: "Topic", back: "A named, multi-subscriber feed of records; physically an append-only log split into partitions. Reading does not delete." },
    { front: "Partition", back: "An ordered, immutable, append-only log within a topic. The unit of parallelism and of ordering." },
    { front: "Offset", back: "A unique, monotonically increasing id per message within a partition. Consumers commit offsets to track position." },
    { front: "Consumer group", back: "Consumers sharing a group.id; each partition is assigned to exactly one consumer in the group for parallel consumption." },
    { front: "Broker", back: "A Kafka server that stores partition logs and serves produce/fetch requests. A cluster = many brokers." },
    { front: "ISR (In-Sync Replicas)", back: "Replicas fully caught up with the partition leader. Only ISR members are eligible for leader election." },
    { front: "Leader vs Follower", back: "Each partition has one leader (handles all reads/writes) and N followers that passively replicate it. A follower is promoted on leader failure." },
    { front: "acks", back: "Producer durability: 0 = fire-and-forget, 1 = leader only, all/-1 = all ISR acknowledged (safest)." },
    { front: "enable.idempotence", back: "Producer setting that de-dupes retries via producer id + sequence number → exactly-once per partition per session." },
    { front: "Log compaction", back: "cleanup.policy=compact keeps at least the latest value per key, GC-ing older values. Good for changelog/state topics." },
    { front: "Retention", back: "How long/large Kafka keeps records (retention.ms / retention.bytes), independent of whether they were consumed. Enables replay." },
    { front: "Exactly-once (EOS)", back: "Idempotent producer + transactions (transactional.id) + consumer read_committed. Streams: exactly_once_v2." },
    { front: "KRaft", back: "Kafka's built-in Raft-based controller quorum replacing ZooKeeper (production 3.3+; ZK removed in 4.0)." },
    { front: "Partitioning key", back: "Record value whose hash picks the destination partition (murmur2 % partitions). Same key → same partition → ordering." },
    { front: "Kafka Connect", back: "Config-driven framework of source/sink connectors to stream data in/out of Kafka without custom code." },
    { front: "Kafka Streams", back: "Java library for stateful stream processing on Kafka topics with local RocksDB state and changelog topics." },
    { front: "Schema Registry", back: "Central store of Avro/Protobuf/JSON schemas with compatibility rules so producers/consumers evolve safely." },
    { front: "Consumer lag", back: "LOG-END-OFFSET − CURRENT-OFFSET. Rising lag = consumers falling behind producers." },
    { front: "Rebalancing", back: "Reassignment of partitions when consumers join/leave a group, driven by the group coordinator." },
    { front: "QueueFullException", back: "Producer buffer fills because it sends faster than brokers accept; add brokers or make the producer block." }
  ],
  quiz: [
    { q: "Kafka guarantees message ordering at which level?", options: ["Across the whole topic", "Within a single partition", "Across a consumer group", "Across the cluster"], answer: 1, explain: "Ordering is guaranteed only within a partition; use a key to keep related events in one partition." },
    { q: "How many consumers in a group can read from one partition at the same time?", options: ["Unlimited", "Exactly one", "One per broker", "Two"], answer: 1, explain: "A partition is assigned to exactly one consumer within a group; extra consumers sit idle." },
    { q: "Which producer setting is safest for durability?", options: ["acks=0", "acks=1", "acks=all", "acks=none"], answer: 2, explain: "acks=all waits for all in-sync replicas to acknowledge before the write is considered committed." },
    { q: "What does the ISR represent?", options: ["Idle standby replicas", "In-sync replicas caught up with the leader", "Internal system records", "Immutable segment registry"], answer: 1, explain: "ISR = In-Sync Replicas; only ISR members are eligible to become leader." },
    { q: "Which delivery semantic is Kafka's common default with manual commit after processing?", options: ["At-most-once", "At-least-once", "Exactly-once", "Best-effort"], answer: 1, explain: "Committing offsets after processing means no loss but possible duplicates → at-least-once." },
    { q: "What replaces ZooKeeper in modern Kafka?", options: ["etcd", "KRaft", "Consul", "Paxos-DB"], answer: 1, explain: "KRaft uses a built-in Raft controller quorum; production-ready since 3.3, ZK removed in 4.0." },
    { q: "cleanup.policy=compact keeps...", options: ["Only the newest record overall", "At least the latest value per key", "Records for exactly 7 days", "The largest messages"], answer: 1, explain: "Log compaction retains at least the latest value for each key, GC-ing older ones." },
    { q: "What determines a producer record's partition when a key is set?", options: ["Round-robin", "Random", "Hash of the key modulo partition count", "Broker id"], answer: 2, explain: "Default partitioner: murmur2(key) % numPartitions, so the same key maps to the same partition." },
    { q: "Consumer lag is defined as...", options: ["Broker CPU time", "LOG-END-OFFSET minus CURRENT-OFFSET", "Number of partitions", "Replication delay"], answer: 1, explain: "Lag = end offset − committed offset; rising lag means consumers trail producers." },
    { q: "Which component moves data in/out of Kafka without custom code?", options: ["Kafka Streams", "Kafka Connect", "Schema Registry", "ZooKeeper"], answer: 1, explain: "Kafka Connect provides config-driven source and sink connectors." },
    { q: "What happens when a partition leader broker fails (with acks=all committed data)?", options: ["Data is lost", "An ISR follower is promoted to leader", "The topic is deleted", "All brokers restart"], answer: 1, explain: "An in-sync replica is elected leader; committed records are preserved." },
    { q: "Why might some consumers in a group never receive messages?", options: ["Wrong topic name", "More consumers than partitions", "acks too high", "Compression enabled"], answer: 1, explain: "A partition goes to one consumer; if consumers exceed partitions, the surplus is idle." },
    { q: "To get exactly-once you combine idempotence with...", options: ["Higher retention", "Transactions and read_committed", "More partitions", "gzip compression"], answer: 1, explain: "Idempotent producer + transactions (transactional.id) + consumer isolation.level=read_committed." },
    { q: "A key risk of increasing a topic's partition count later is...", options: ["Data loss on brokers", "Breaking key→partition mapping for existing keys", "Higher acks", "Losing ZooKeeper"], answer: 1, explain: "Kafka doesn't reshuffle existing data, so key-based ordering/co-location breaks for old keys." },
    { q: "What is the main reason for frequent consumer rebalances?", options: ["Too few topics", "GC pauses / slow processing exceeding poll interval", "Compression", "Small messages"], answer: 1, explain: "If a consumer misses heartbeats / exceeds max.poll.interval.ms it's considered dead, triggering a rebalance." }
  ],
  qa: [
    { level: "basic", q: "What is Apache Kafka and its core components?", a: "A distributed event-streaming platform / commit log for high-throughput, low-latency real-time feeds. Core components: producers, consumers (and groups), topics split into partitions, brokers (cluster), and coordination via ZooKeeper or KRaft. Four APIs: Producer, Consumer, Streams, Connect." },
    { level: "basic", q: "What is a topic and how does it differ from a queue?", a: "A topic is a named, multi-subscriber feed stored as an append-only log across partitions. Unlike a queue, reading does not delete the record — data persists for the retention window and many independent consumer groups can each read the full stream." },
    { level: "basic", q: "What is the significance of an offset?", a: "A unique, sequential id per message within a partition. Consumers commit offsets to track position, enabling resume and replay from any point." },
    { level: "basic", q: "What is a broker?", a: "A Kafka server that stores partition logs on disk and serves produce/fetch requests. A cluster is a set of brokers with partitions and replicas spread across them." },
    { level: "basic", q: "What is a consumer group?", a: "A set of consumers sharing a group.id. Each partition is assigned to exactly one consumer in the group for parallel, load-balanced consumption. Different groups each get a full independent copy." },
    { level: "basic", q: "What is ZooKeeper's role in Kafka?", a: "A coordination service for broker membership, controller/leader election, config and metadata (and, in old versions, consumer offsets). Since 2.8/3.3+ KRaft replaces it with a built-in Raft quorum." },
    { level: "intermediate", q: "How does Kafka ensure fault tolerance and high availability?", a: "Through replication: each partition has a leader and N follower replicas on different brokers. Producers write to the leader, followers replicate. On leader failure an in-sync replica is promoted. acks=all + min.insync.replicas ensure committed data survives broker loss." },
    { level: "intermediate", q: "What is ISR and what does a lagging replica signify?", a: "ISR = In-Sync Replicas, the followers fully caught up with the leader; only they can become leader. A replica staying out of the ISR means it can't fetch as fast as the leader accumulates data (slow disk/network/GC)." },
    { level: "intermediate", q: "How do you achieve message ordering?", a: "Ordering holds only within a partition. Route related events to the same partition using a consistent key. With the idempotent producer keep max.in.flight.requests.per.connection <= 5 so retries don't reorder." },
    { level: "intermediate", q: "What is a partitioning key?", a: "A record value whose hash (default murmur2 % partitions) picks the destination partition. Same key → same partition → ordering and co-location. Custom partitioners are supported; no key → sticky/round-robin." },
    { level: "intermediate", q: "Explain leader and follower.", a: "Each partition has one leader replica handling all reads and writes and zero or more followers that passively replicate it. On leader failure a follower takes over, balancing load and providing HA." },
    { level: "intermediate", q: "What is the retention period for?", a: "It controls how long (retention.ms) or how many bytes (retention.bytes) Kafka keeps records, independent of consumption. Exceeded segments are deleted to free space. Decoupling from consumption enables replay and multiple consumers." },
    { level: "intermediate", q: "What is the role of Kafka Connect?", a: "A scalable, fault-tolerant, config-driven integration framework: source connectors ingest external data into Kafka and sink connectors push it out (JDBC, S3, Elasticsearch, Debezium CDC) without custom code." },
    { level: "intermediate", q: "What is Kafka Streams and its use cases?", a: "A Java library for stateful stream processing on Kafka topics — filter, transform, join, aggregate, window — with local RocksDB state backed by changelog topics. Use cases: real-time ETL, enrichment, fraud detection, materialized views. Exactly-once capable." },
    { level: "advanced", q: "How do you get exactly-once semantics?", a: "Enable the idempotent producer (de-dupes retries via producer id + sequence number) and wrap sends + offset commits in a transaction (transactional.id). Consumers read with isolation.level=read_committed. Kafka Streams: processing.guarantee=exactly_once_v2." },
    { level: "advanced", q: "How do you choose the number of partitions?", a: "Partition count bounds max consumer parallelism (one consumer per partition per group), so over-provision toward peak. Trade-offs: more open files, more metadata, longer leader failover, costlier offset checkpointing. ~10k partitions/cluster is workable; adding partitions later breaks key→partition mapping." },
    { level: "advanced", q: "Why are there many rebalances in the consumer log?", a: "Usually consumer-side GC pauses or slow processing exceeding session.timeout.ms / max.poll.interval.ms, so the coordinator thinks the consumer died. Tune GC, max.poll.records, timeouts; use static membership or the cooperative-sticky assignor." },
    { level: "advanced", q: "When does QueueFullException occur in the producer?", a: "When the producer's in-memory buffer fills because it sends faster than brokers accept (async mode). Add brokers to spread load, or make the producer block instead of drop by tuning buffer.memory / max.block.ms." },
    { level: "advanced", q: "How does Kafka achieve such high throughput?", a: "Sequential disk I/O + OS page cache, zero-copy transfer (sendfile), batching and compression of records, partition-level parallelism, and a pull-based consumer model that batches fetches. It routinely exceeds 100k msgs/sec." },
    { level: "advanced", q: "How does Kafka guarantee durability?", a: "Records are persisted to disk in append-only segments, replicated to followers, and acknowledged as committed only once the ISR has them (acks=all, min.insync.replicas>=2). Retention keeps them available for replay." },
    { level: "advanced", q: "Can Kafka run without ZooKeeper?", a: "In legacy versions no — brokers depended on ZK for membership, election and metadata. Since 2.8 (preview) / 3.3+ (production) KRaft replaces ZooKeeper with an internal Raft controller quorum; ZK is removed in Kafka 4.0." },
    { level: "scenario", q: "A consumer group's lag keeps climbing during peak hours. How do you diagnose and fix it?", a: "Check lag with kafka-consumer-groups.sh --describe (LAG = LOG-END-OFFSET − CURRENT-OFFSET). Add consumers up to the partition count; if maxed, increase partitions; speed up processing (batch writes, async I/O, raise max.poll.records); scale sinks; check for rebalances/GC. Monitor via JMX/Burrow/Prometheus.", code: { lang: "bash", src: "kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group my_group" } },
    { level: "scenario", q: "You need strict per-customer ordering plus high throughput. How?", a: "Use the customer id as the message key so each customer's events land in the same partition (ordered) while different customers spread across partitions (parallel). Keep idempotence and max.in.flight <= 5 to preserve order under retries." },
    { level: "scenario", q: "A payment must never be processed twice. What config?", a: "Exactly-once: enable.idempotence=true, a transactional.id so produce + offset-commit are atomic, and consumers with isolation.level=read_committed. Or make the consumer idempotent by deduping on the payment id atop at-least-once delivery." },
    { level: "scenario", q: "A broker dies. What happens to stored data?", a: "For partitions it led, an ISR follower is promoted to leader (brief unavailability during election). Committed records (acks=all + min.insync.replicas) aren't lost. Kafka doesn't auto re-replicate the dead broker's data — bring up a replacement with the same broker id or use the partition-reassignment tool." },
    { level: "scenario", q: "How would you mirror an operational Postgres DB into the data lake in near real time?", a: "Use a Debezium source connector on Kafka Connect to tail the Postgres WAL and emit row-level change events to compacted per-table topics (cleanup.policy=compact). An S3 sink connector lands Avro governed by Schema Registry; Hive/Athena external tables query it. Exactly-once and offset tracking prevent gaps or duplicates.", code: { lang: "bash", src: "kafka-topics.sh --alter --bootstrap-server localhost:9092 --topic pg.public.orders --config cleanup.policy=compact" } }
  ],
  scenarios: [
    { title: "Real-time clickstream analytics", problem: "A retail site emits millions of clicks/sec and needs sub-minute funnels and recommendations.", solution: "Web servers produce click events to a `clicks` topic keyed by session_id (order per session). Spark Structured Streaming consumes with startingOffsets=latest, does windowed aggregations, and writes rollups to a serving store; a Kafka Streams job maintains a compacted user-profile topic. acks=all + RF3 give durability; consumer lag drives Spark autoscaling.", stack: ["Kafka", "Spark Structured Streaming", "Kafka Streams", "Grafana"] },
    { title: "CDC from OLTP to the data lake", problem: "Mirror an operational Postgres DB into the lake in near-real-time without nightly batch loads.", solution: "Debezium source connector on Kafka Connect tails the Postgres WAL, emitting change events to per-table compacted topics. An S3 sink connector lands Avro (schemas governed by Schema Registry) in partitioned paths; Hive/Athena query them. Exactly-once + offset tracking prevent gaps and duplicates.", stack: ["Postgres", "Debezium", "Kafka Connect", "Schema Registry", "Hive"] },
    { title: "Event-driven microservices with audit log", problem: "Decouple an order pipeline so services scale/fail independently, with a replayable audit trail.", solution: "Orders service publishes order-created events (key = order_id). Payment, Shipping and Notification are separate consumer groups, each getting the full stream and scaling to the partition count. Retention gives a replayable audit log; transactions provide exactly-once. New analytics consumers attach later and replay from earliest.", stack: ["Kafka", "Kafka Streams", "Microservices"] },
    { title: "IoT ingestion with backpressure smoothing", problem: "Bursty IoT telemetry overwhelms downstream processors during spikes.", solution: "Devices produce to a telemetry topic keyed by device_id with snappy compression and linger.ms batching. Kafka's durable log absorbs bursts while Flink consumes at a steady rate doing windowed anomaly detection to an alerts topic. Retention allows reprocessing after outages; consumer lag is the autoscaling backpressure signal.", stack: ["Kafka", "Apache Flink", "MQTT/IoT"] }
  ]
});
