# Apache Kafka — Complete Study Guide

## Overview

**Apache Kafka** is an open-source **distributed event-streaming platform** originally built at LinkedIn and donated to the Apache Software Foundation. Written in Scala and Java, it provides a **unified, high-throughput, low-latency** platform for handling real-time data feeds. At its heart Kafka is a **distributed, replicated, append-only commit log**: producers append records, consumers read them at their own pace, and records are retained on disk for a configurable window regardless of whether anyone has consumed them.

**Where it fits in a data pipeline:** Kafka is the **central nervous system** of a modern data platform — the durable buffer that decouples data producers (apps, DBs, IoT, click-streams) from consumers (analytics, ML, search indexers, data lakes). It sits between operational systems and downstream processing (Spark, Flink, warehouses, Elasticsearch), absorbing bursts and smoothing backpressure.

**When to use it:**
- Real-time streaming / event-driven microservices (pub-sub at scale, 100k+ msgs/sec).
- Decoupling services — many producers and many independent consumer groups on the same data.
- Log/metrics aggregation, change-data-capture (CDC), stream processing, replayable event sourcing.

**When *not* to use it:**
- Simple request/reply RPC or low-volume task queues (RabbitMQ / SQS are simpler).
- When you need per-message TTL, priority queues, or complex routing (Kafka has none natively).
- Tiny deployments where the operational cost of a cluster (brokers + ZK/KRaft) is not justified.
- As a database/system-of-record for random point lookups (it's a log, not a key-value store).

---

## Core Concepts

| Concept | What it is |
|---|---|
| **Topic** | A named category/feed of messages; a logical stream. Multi-subscriber, append-only. |
| **Partition** | A topic is split into partitions — each an ordered, immutable, append-only log. The unit of parallelism and ordering. |
| **Offset** | A unique, monotonically increasing 64-bit id per message *within a partition*. Consumers track position by committing offsets. |
| **Producer** | Client that publishes (appends) records to topics. Chooses the target partition (key hash, round-robin, or custom partitioner). |
| **Consumer** | Client that reads records from partitions, tracking its offset. Pulls data (pull model). |
| **Consumer Group** | A set of consumers sharing a `group.id`. Kafka assigns each partition to exactly one consumer in the group → parallel, load-balanced consumption. |
| **Broker** | A Kafka server that stores partition data and serves produce/fetch requests. A cluster = many brokers. |
| **Cluster** | Group of brokers working together; topics/partitions are distributed and replicated across them. |
| **Replica** | A copy of a partition on another broker for fault tolerance. One **leader**, N **followers**. |
| **ISR** | In-Sync Replicas — the set of replicas fully caught up with the leader. Only ISR members are eligible to become leader. |
| **ZooKeeper / KRaft** | Coordination layer: metadata, leader election, cluster membership. ZooKeeper (legacy) → KRaft (built-in Raft, ZK-free) since Kafka 2.8+/3.x. |

### Ordering guarantee
Kafka guarantees ordering **only within a partition**, not across partitions of a topic. To preserve order for related events (e.g. all events for one user), send them with the **same key** so they hash to the same partition. A single partition gives total order but caps parallelism at one consumer.

### Log & retention
The "log" here is the *data log*, not an application log — an ordered, append-only byte sequence. Kafka retains **all** published records for a configurable window (`retention.ms`, default 7 days) or size (`retention.bytes`), independent of consumption. This is what makes **replay** possible.

### Log compaction
An alternative to time/size retention. With `cleanup.policy=compact`, Kafka keeps **at least the latest value for each key**, garbage-collecting older values. Ideal for changelog/CDC topics and Kafka Streams state stores — the topic becomes a compacted "latest state" table.

### Delivery semantics

| Semantic | Meaning | How to get it |
|---|---|---|
| **At-most-once** | Messages may be lost, never redelivered. | Commit offset *before* processing; `acks=0/1`, no retries. |
| **At-least-once** | Never lost, but may be duplicated. | Commit offset *after* processing; `acks=all` + retries. (Default, most common.) |
| **Exactly-once (EOS)** | Each message effected exactly once. | Idempotent producer (`enable.idempotence=true`) + transactions (`transactional.id`) + `isolation.level=read_committed`. Kafka Streams gives this with `processing.guarantee=exactly_once_v2`. |

### Producer key settings

| Setting | Purpose |
|---|---|
| `acks` | Durability: `0` (fire-and-forget), `1` (leader only), `all`/`-1` (all ISR — safest). |
| `enable.idempotence=true` | De-dupes retries → exactly-once *per partition per session*. Sets `acks=all` implicitly. |
| `retries` / `delivery.timeout.ms` | Auto-retry transient failures. |
| `batch.size` / `linger.ms` | Batching — wait up to `linger.ms` to fill a `batch.size` batch → higher throughput. |
| `compression.type` | `snappy`/`lz4`/`zstd`/`gzip` — shrinks network + disk, boosts throughput. |
| `max.in.flight.requests.per.connection` | Keep ≤5 with idempotence to preserve ordering under retries. |
| `partitioner` / key | Key's hash picks the partition (default `murmur2 % numPartitions`); no key → sticky/round-robin. |

---

## Architecture

```
                         ┌──────────────────────────────────────────┐
   Producers             │            KAFKA  CLUSTER                 │        Consumer Groups
                         │                                          │
  ┌──────────┐  produce  │  Broker 1        Broker 2      Broker 3   │  fetch   ┌──────────────┐
  │ App / DB ├──────────▶│ ┌──────────┐   ┌──────────┐  ┌─────────┐ │◀────────▶│  Group A     │
  │ (key K)  │           │ │ TopicT   │   │ TopicT   │  │ TopicT  │ │          │ c0 → P0      │
  └──────────┘           │ │ P0 LEADER│──▶│ P0 follow│  │P0 follow│ │          │ c1 → P1      │
                         │ │ P1 follow│◀──│ P1 LEADER│  │P1 follow│ │          └──────────────┘
  ┌──────────┐           │ │ P2 follow│   │ P2 follow│  │P2 LEADER│ │          ┌──────────────┐
  │ App 2    ├──────────▶│ └──────────┘   └──────────┘  └─────────┘ │◀────────▶│  Group B     │
  └──────────┘           │      ▲  ISR replication (leader→follower) │          │ (full copy)  │
                         └──────┼───────────────────────────────────┘          └──────────────┘
                                │ metadata, leader election, membership
                         ┌──────┴───────────────────────────────────┐
                         │   ZooKeeper ensemble   OR   KRaft quorum  │
                         │   (legacy)                  (controllers) │
                         └──────────────────────────────────────────┘
```

**How it interacts:**
1. **Producer** looks up partition metadata from any broker, picks a partition (key hash), and sends the record to that partition's **leader** broker.
2. The **leader** appends to its log; **follower** replicas fetch and replicate. Once all **ISR** members have the record, it is "committed" (with `acks=all`).
3. **Consumers** in a group each own a subset of partitions and pull records from the leader, committing offsets to the internal `__consumer_offsets` topic.
4. On broker failure, the **controller** (elected via ZooKeeper/KRaft) promotes an ISR follower to leader — no data loss for committed records.
5. **Rebalancing** reassigns partitions when consumers join/leave a group; the **group coordinator** broker drives it.

**Ecosystem components:**
- **Kafka Connect** — declarative, scalable framework for streaming data in/out of Kafka via reusable **source** and **sink** connectors (JDBC, S3, Elasticsearch, Debezium CDC). No code for common integrations.
- **Kafka Streams** — a Java library for building stateful stream-processing apps (map/filter/join/aggregate/windowing) directly on Kafka, with local RocksDB state stores backed by changelog topics. Exactly-once capable.
- **Schema Registry** (Confluent) — central store of Avro/Protobuf/JSON schemas with compatibility enforcement, so producers/consumers agree on data shape and evolve safely.

---

## Hands-on / Commands / Code

### Topic management (`kafka-topics`)
```bash
# Create a topic with 3 partitions, replication factor 3
kafka-topics.sh --create --bootstrap-server localhost:9092 \
  --topic orders --partitions 3 --replication-factor 3

# (legacy ZooKeeper form)
kafka-topics.sh --create --zookeeper localhost:2181 \
  --replication-factor 1 --partitions 3 --topic job_result

# List / describe
kafka-topics.sh --list --bootstrap-server localhost:9092
kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic orders

# Add partitions (WARNING: breaks key→partition ordering for existing keys)
kafka-topics.sh --alter --bootstrap-server localhost:9092 --topic orders --partitions 6

# Set retention (SLA) — 8 hours, then messages are deleted
kafka-topics.sh --alter --zookeeper localhost:2181 --topic mytopic --config retention.ms=28800000

# Enable log compaction on a topic
kafka-topics.sh --alter --bootstrap-server localhost:9092 --topic user-state \
  --config cleanup.policy=compact

# Purge a topic (drop retention to 1s, wait, then reset)
kafka-topics.sh --zookeeper localhost:2181 --alter --topic mytopic --config retention.ms=1000
kafka-topics.sh --zookeeper localhost:2181 --alter --topic mytopic --delete-config retention.ms

# Delete a topic (needs delete.topic.enable=true on brokers)
kafka-topics.sh --delete --bootstrap-server localhost:9092 --topic mytopic
```

### Console producer / consumer
```bash
# Produce interactively
kafka-console-producer.sh --broker-list localhost:9092 --topic test
# with keys:
kafka-console-producer.sh --broker-list localhost:9092 --topic orders \
  --property parse.key=true --property key.separator=:

# Consume from the beginning
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test --from-beginning
```

### Offsets & consumer groups
```bash
# Earliest / latest offset still in a topic
kafka-run-class.sh kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic mytopic --time -2
kafka-run-class.sh kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic mytopic --time -1

# List consumer groups
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# Describe a group — shows CURRENT-OFFSET, LOG-END-OFFSET and LAG per partition
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group my_consumer_group

# Reset offsets to earliest for a group
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group my_consumer_group \
  --topic orders --reset-offsets --to-earliest --execute
```

### Producer (Java)
```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
props.put("acks", "all");                 // wait for all ISR → durable
props.put("enable.idempotence", "true");  // exactly-once per partition, no dup on retry
props.put("linger.ms", "10");             // batch for throughput
props.put("compression.type", "snappy");

try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
    for (int i = 0; i < 100; i++) {
        // key = userId → same partition → per-user ordering
        ProducerRecord<String, String> record =
            new ProducerRecord<>("orders", "user-" + (i % 10), "event-" + i);
        producer.send(record, (meta, ex) -> {
            if (ex != null) ex.printStackTrace();
            else System.out.printf("p=%d offset=%d%n", meta.partition(), meta.offset());
        });
    }
}
```

### Consumer (Java)
```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("group.id", "order-processors");            // consumer group
props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
props.put("enable.auto.commit", "false");             // manual commit → at-least-once
props.put("auto.offset.reset", "earliest");           // start at beginning if no committed offset

try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
    consumer.subscribe(List.of("orders"));
    while (true) {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
        for (ConsumerRecord<String, String> r : records) {
            process(r.value());                       // do work FIRST
        }
        consumer.commitSync();                        // THEN commit → at-least-once
    }
}
```

---

## Q&A

### Basic

**Q: What is Apache Kafka and what are its core components?**
A: A distributed event-streaming platform / distributed commit log for high-throughput, low-latency real-time data feeds. Core components: **Producers**, **Consumers** (and consumer groups), **Topics** (split into **partitions**), **Brokers** (the cluster), and a coordination layer (**ZooKeeper** or **KRaft**). Four core APIs: Producer, Consumer, Streams, Connect.

**Q: What is a Kafka topic and how does it differ from a queue?**
A: A topic is a named, multi-subscriber feed of records, physically an append-only log split across partitions. Unlike a traditional queue, reading does **not** remove the message — records persist for the retention window and **many independent consumer groups** can each read the full stream. A queue typically delivers each message to one consumer and then deletes it.

**Q: What is the significance of an offset?**
A: The offset is a unique, sequential id assigned to each message within a partition. Consumers track their position by committing offsets, enabling them to resume exactly where they left off and to replay from any point.

**Q: What is a broker?**
A: A broker is a Kafka server that stores partition logs on disk and serves produce/fetch requests. A cluster is a set of brokers; partitions and replicas are spread across them for scale and fault tolerance.

**Q: What is a consumer group?**
A: A set of consumers sharing a `group.id`. Kafka assigns each partition to exactly one consumer in the group, giving parallel, load-balanced consumption. Different groups each get a full independent copy of the stream.

**Q: What is ZooKeeper's role in Kafka?**
A: ZooKeeper is a coordination service used (in legacy Kafka) for broker membership, controller/leader election, config management, and (older versions) storing consumer offsets. Since Kafka 2.8/3.x, **KRaft** replaces it with a built-in Raft quorum, removing the ZooKeeper dependency.

### Intermediate

**Q: How does Kafka ensure fault tolerance and high availability?**
A: Through **replication**. Each partition has a leader and N follower replicas on different brokers. Producers write to the leader; followers replicate. If the leader broker dies, an **in-sync replica (ISR)** is promoted to leader. Setting `acks=all` and `min.insync.replicas` ensures committed data survives broker loss.

**Q: What is ISR and what does it mean if a replica stays out of the ISR?**
A: ISR = In-Sync Replicas, the replicas fully caught up with the leader. Only ISR members can be elected leader (with default `unclean.leader.election=false`). A follower staying out of the ISR for a long time means it can't fetch data as fast as the leader accumulates it — it's lagging (slow disk/network/GC).

**Q: How do you achieve message ordering?**
A: Ordering is guaranteed only *within a partition*. Route related events to the same partition using a consistent **key** (its hash picks the partition). With the idempotent producer keep `max.in.flight.requests.per.connection ≤ 5` so retries don't reorder. A single partition gives total ordering but no consumer parallelism.

**Q: What is a partitioning key?**
A: A value on the producer record whose hash determines the destination partition (default `murmur2(key) % numPartitions`). Same key → same partition → ordering + co-location. Custom partitioners are supported. No key → sticky/round-robin distribution.

**Q: Explain leader and follower.**
A: Every partition has one **leader** replica handling all reads and writes, and zero or more **followers** that passively replicate the leader. On leader failure a follower takes over. This balances load and provides HA.

**Q: What is the retention period for?**
A: It controls how long Kafka keeps records (`retention.ms`) or how many bytes (`retention.bytes`), *regardless of consumption*. When exceeded, old segments are deleted to free space. This decoupling from consumption is what enables replay and multiple independent consumers.

**Q: What is the role of Kafka Connect?**
A: A framework for scalable, fault-tolerant, config-driven integration — **source connectors** ingest external data into Kafka, **sink connectors** push Kafka data out (JDBC, S3, Elasticsearch, Debezium CDC), all without custom producer/consumer code.

**Q: What is Kafka Streams and its use cases?**
A: A Java library for stateful stream processing directly on Kafka topics — filtering, transforming, joining, aggregating, windowing. Local state lives in RocksDB backed by changelog topics. Use cases: real-time ETL, enrichment, fraud/anomaly detection, materialized views, sessionization. Supports exactly-once.

### Advanced

**Q: How do you get exactly-once semantics?**
A: Enable the **idempotent producer** (`enable.idempotence=true`, de-dupes retries via producer id + sequence number) and wrap sends + offset commits in a **transaction** (`transactional.id`). Consumers read with `isolation.level=read_committed`. Kafka Streams packages this as `processing.guarantee=exactly_once_v2`.

**Q: How do you choose the number of partitions?**
A: Partition count bounds maximum consumer parallelism (each partition → one consumer per group), so over-provision toward expected peak parallelism. Trade-offs: more partitions = more open files, more ZK/metadata, longer leader failover, more expensive offset checkpointing. Clusters up to ~10k partitions are workable. You can add partitions later but it **breaks key→partition mapping** for existing keys.

**Q: Why do some consumers in a group never receive messages?**
A: Because a partition is the smallest unit of distribution — if there are more consumers than partitions, the extra consumers sit idle. Fix by increasing the partition count of the topic.

**Q: Why are there many rebalances in the consumer log?**
A: Common cause is consumer-side GC pauses (or slow processing) exceeding `session.timeout.ms` / `max.poll.interval.ms`, so the group coordinator thinks the consumer died and triggers a rebalance. Tune GC, `max.poll.records`, and heartbeat/session timeouts; use static membership or the cooperative-sticky assignor to reduce churn.

**Q: When does QueueFullException occur in the producer?**
A: When the producer's in-memory buffer fills because it's sending faster than brokers can accept (async mode). Add brokers to spread load, or make the producer **block** instead of drop by tuning buffer/timeout (`buffer.memory`, `max.block.ms`).

**Q: How does Kafka guarantee durability?**
A: Records are persisted to disk in append-only segments (page-cache + sequential I/O), replicated to followers, and only acknowledged as committed once the ISR has them (`acks=all`, `min.insync.replicas ≥ 2`). Retention keeps them available for replay.

**Q: How does Kafka achieve such high throughput?**
A: Sequential disk I/O + OS page cache, **zero-copy** transfer (`sendfile`), **batching** and **compression** of records, partition-level parallelism, and a pull-based consumer model that lets consumers batch fetches. It routinely exceeds 100k msgs/sec.

**Q: Can Kafka be used without ZooKeeper?**
A: In legacy versions, no — brokers depended on ZK for membership, leader election, and metadata. Since Kafka 2.8 (preview) / 3.3+ (production) the **KRaft** mode replaces ZooKeeper with an internal Raft-based controller quorum, and ZooKeeper is removed entirely in Kafka 4.0.

### Scenario-based

**Q: A consumer group's lag keeps climbing during peak hours. How do you diagnose and fix it?**
A: Check lag with `kafka-consumer-groups.sh --describe` (LAG = LOG-END-OFFSET − CURRENT-OFFSET). Lag means consumers can't keep up with producers. Options: (1) **add consumers up to the partition count** to raise parallelism; if already maxed, **increase partitions**; (2) speed up processing (batch DB writes, async I/O, raise `max.poll.records`); (3) scale out sink systems; (4) check for frequent rebalances/GC. Monitor via JMX / Burrow / Prometheus + Grafana.

**Q: You need strict ordering of all events for each customer but also high throughput. How?**
A: Use the customer id as the **message key** so each customer's events always land in the same partition (ordered), while different customers spread across many partitions (parallel). Keep the idempotent producer and `max.in.flight ≤ 5` to preserve order under retries.

**Q: A downstream system must never process a payment twice. What Kafka config?**
A: Exactly-once: `enable.idempotence=true`, a `transactional.id` so produce + offset-commit are atomic, and consumers with `isolation.level=read_committed`. Or make the consumer **idempotent** on a business key (dedupe by payment id) on top of at-least-once delivery.

**Q: A broker dies. What happens to in-flight and stored data?**
A: For partitions it led, an ISR follower is promoted to leader (brief unavailability during election). Committed records (`acks=all` + `min.insync.replicas`) are not lost. Kafka does **not** auto re-replicate the dead broker's data — you bring up a replacement broker with the same broker id and it re-replicates, or reassign partitions with the partition-reassignment tool.

---

## Real-World Scenarios

### 1) Real-time clickstream analytics — Web app → Kafka → Spark → dashboards
**Problem:** A retail site emits millions of clicks/sec; you need sub-minute funnels and product recommendations.
**Solution:** Web servers produce click events to a `clicks` topic partitioned by `session_id` (order per session). **Spark Structured Streaming** subscribes with `startingOffsets=latest`, does windowed aggregations, and writes rollups to a serving store; a Kafka Streams job maintains a compacted `user-profile` topic for recs. `acks=all` + replication factor 3 guarantee durability; consumer lag is monitored to autoscale Spark executors.
**Stack:** Kafka, Spark Structured Streaming, Kafka Streams, Grafana

### 2) Change-data-capture from OLTP to the data lake — Postgres → Debezium/Kafka Connect → S3 → Hive
**Problem:** Mirror an operational Postgres DB into the lake in near-real-time without nightly Sqoop batch loads.
**Solution:** **Debezium** source connector (on **Kafka Connect**) tails the Postgres WAL and emits row-level change events to per-table topics with `cleanup.policy=compact` (latest state per key). An **S3 sink connector** lands Avro (schemas governed by **Schema Registry**) into partitioned paths; **Hive**/Athena external tables query them. Exactly-once and offset tracking prevent gaps or duplicates.
**Stack:** Postgres, Debezium, Kafka Connect, Schema Registry, S3, Hive

### 3) Event-driven microservices with an audit log — Orders service → Kafka → Payment/Shipping/Notification
**Problem:** Decouple an order pipeline so services scale and fail independently, with a replayable audit trail.
**Solution:** The Orders service publishes `order-created` events (key = `order_id`). Payment, Shipping, and Notification are **separate consumer groups**, each getting the full stream and scaling by adding consumers up to the partition count. Kafka's retention gives a replayable audit log; transactions provide exactly-once between the order write and downstream commits. New consumers (e.g. analytics) attach later and replay from `earliest`.
**Stack:** Kafka, Kafka Streams, microservices

### 4) IoT ingestion with backpressure smoothing — Sensors → Kafka → Flink → alerting
**Problem:** Bursty IoT telemetry overwhelms downstream processors during spikes.
**Solution:** Devices produce to a `telemetry` topic (partitioned by `device_id`, `snappy` compression, `linger.ms` batching). Kafka's durable log **absorbs bursts** as a buffer while **Flink** consumes at a steady rate, doing windowed anomaly detection and emitting alerts to an `alerts` topic. Retention allows reprocessing after a downstream outage; consumer lag is the backpressure signal for autoscaling.
**Stack:** Kafka, Apache Flink, IoT/MQTT bridge

---

## Cheat Sheet

- **Topic** = feed; **Partition** = ordered append-only log (unit of parallelism/order); **Offset** = position in a partition.
- **Ordering** guaranteed **only within a partition** → use a **key** for per-entity order.
- **Consumer group**: 1 partition → exactly 1 consumer in the group; extra consumers idle. Different groups = full independent copies.
- **Replication**: 1 leader + N followers; **ISR** = caught-up replicas; only ISR can become leader.
- **Durability**: `acks=all` + `min.insync.replicas>=2` + replication factor 3.
- **Semantics**: at-most-once (commit before), at-least-once (commit after — default), exactly-once (idempotence + transactions + `read_committed`).
- **Retention**: time (`retention.ms`, default 7d) or size (`retention.bytes`); independent of consumption → enables replay.
- **Log compaction** (`cleanup.policy=compact`): keep latest value per key → changelog/state topics.
- **Throughput**: sequential I/O, zero-copy, batching (`batch.size`/`linger.ms`), compression, more partitions.
- **KRaft** replaces ZooKeeper (3.3+ prod; ZK removed in 4.0).
- **Ecosystem**: Connect (integration, no code), Streams (stateful processing), Schema Registry (Avro/Protobuf governance).
- **Monitor lag**: `kafka-consumer-groups.sh --describe --group G` → LAG = LOG-END-OFFSET − CURRENT-OFFSET.

```bash
# Everyday commands
kafka-topics.sh --create --bootstrap-server localhost:9092 --topic t --partitions 6 --replication-factor 3
kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic t
kafka-console-producer.sh --broker-list localhost:9092 --topic t
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic t --from-beginning
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group g   # lag
```
