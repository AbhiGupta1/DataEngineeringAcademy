# Apache Flink — Complete Study Guide

## Overview

**Apache Flink** is a distributed **stream-processing engine** for stateful computations over unbounded and bounded data streams. Where most batch engines treat a stream as "a series of small batches," Flink treats **the stream as the fundamental abstraction** and batch as a special, finite case of streaming. This "stream-first" design is what makes Flink the reference implementation for low-latency, exactly-once, event-time processing in modern data platforms.

**The problem it solves.** Businesses increasingly need answers *now*, not in tomorrow's batch report: fraud scoring within milliseconds of a swipe, real-time inventory, live ML feature computation, sub-second dashboards, streaming ETL into a warehouse/lakehouse. Doing this correctly is hard because real-world events arrive **out of order and late**, and a long-running job must not lose or double-count data when a machine dies. Flink's core value is delivering **correct, exactly-once, event-time results with millisecond latency** on data that is messy and infinite.

**Where it sits in a modern data platform.** Flink is the *processing* layer of a streaming stack:

```
Sources                Processing            Sinks / Serving
--------               ----------            ---------------
Kafka / Kinesis  ──►                    ──►  Kafka (enriched topics)
CDC (Debezium /       ┌─────────────┐        Iceberg / Delta / Paimon (lakehouse)
  Flink CDC)     ──►  │   FLINK     │   ──►  Snowflake / ClickHouse / Pinot
IoT / logs       ──►  │  (stateful) │        Elasticsearch / OpenSearch
Pulsar           ──►  └─────────────┘   ──►  JDBC (Postgres/MySQL), Redis, Cassandra
```

It complements — rather than replaces — batch tools. A common pattern: **Flink** for the real-time path (streaming ETL, CDC, alerting, features) and **Spark/dbt/Snowflake** for heavy historical/batch transforms, with both writing to the same lakehouse tables (Iceberg/Paimon) so streaming and batch stay consistent.

**When to use Flink**
- You need **event-time correctness** with out-of-order data (watermarks, allowed lateness).
- You need **large keyed state** (joins, dedup, sessionization, aggregations) with **exactly-once**.
- You need **millisecond-to-second latency**, not seconds-to-minutes.
- You need **CEP** (pattern detection) or continuous **Flink SQL** on streams.
- Streaming **CDC** replication/enrichment from operational databases.

**When to avoid / reconsider**
- Pure batch analytics with no latency requirement → Spark/dbt/Snowflake are simpler and cheaper.
- Tiny app-embedded stream logic tied to Kafka only → **Kafka Streams** (a library, no cluster) may be lighter.
- Ad-hoc interactive SQL exploration → a warehouse/query engine, not a streaming job.
- Very small data / cron-style jobs → the operational overhead of a always-on Flink cluster isn't justified.

---

## Core Concepts

### Stream-first vs micro-batch

| Aspect | Flink (true streaming) | Spark Structured Streaming (micro-batch*) |
|---|---|---|
| Processing model | Record-at-a-time, continuous operators | Small batches (default) triggered on an interval |
| Latency | Milliseconds | Hundreds of ms → seconds (batch interval bound) |
| Event-time & watermarks | First-class, per-record | Supported, but evaluated per micro-batch |
| State | Native keyed/operator state, RocksDB-backed | State store (HDFS/RocksDB) per batch |
| Backpressure | Natural, credit-based flow control | Handled via batch sizing / rate limits |
| Windows | Fine-grained, session windows native | Windowing supported; session windows more limited |

*Spark added a **Continuous Processing** mode and, in Spark 3.5+, **RocksDB** state and better latency, but its production default remains micro-batch. Flink is streaming from the ground up.

### Notions of time

- **Event time** — when the event *actually happened* (embedded in the record, e.g., `click_ts`). Gives **deterministic, reproducible** results regardless of when data arrives or is reprocessed. The default for correctness.
- **Ingestion time** — when the event *entered Flink* (source assigns timestamp). A compromise: more stable than processing time, less accurate than event time.
- **Processing time** — the wall-clock of the machine when the operator processes it. Lowest latency, no watermarks needed, but **non-deterministic** and wrong under lateness/replay.

### Watermarks & late data

A **watermark** is a special record flowing with the stream that asserts: *"event time has advanced to T; expect (almost) no events with timestamp ≤ T anymore."* Watermarks let Flink decide **when a window is complete** despite out-of-order arrival.

- A **bounded-out-of-orderness** strategy with e.g. 5s lag emits `watermark = maxSeenEventTime - 5s`.
- When the watermark passes a window's end, the window **fires**.
- **Late data** = an event whose timestamp is below the current watermark. By default it is **dropped**. You can:
  - Set **allowed lateness** — keep the window state around longer so late events re-trigger/refine the result.
  - Route dropped-late events to a **side output** for separate handling.
- **Idle sources** can stall watermarks; mark them idle so the global watermark (the *minimum* across parallel inputs) keeps advancing.

### Windows

| Window | Behavior | Typical use |
|---|---|---|
| **Tumbling** | Fixed size, non-overlapping (e.g., every 1 min) | Per-minute counts, billing buckets |
| **Sliding** | Fixed size + slide (e.g., 10 min window every 1 min) | Moving averages, rolling metrics |
| **Session** | Gap-based; closes after inactivity of *gap* duration | User sessions, "bursts" of activity |
| **Global** | One window per key; needs a custom trigger | Custom counting/trigger logic |

Windows are usually **keyed** (`keyBy` then `window`) so each key aggregates independently and in parallel.

### State: keyed vs operator

- **Keyed state** — scoped to a *key* (after `keyBy`). Each key gets its own `ValueState`, `ListState`, `MapState`, `ReducingState`, `AggregatingState`. This is the workhorse for joins, dedup, aggregations, sessionization. Automatically **redistributed** when parallelism changes (state is partitioned by key group).
- **Operator state** — scoped to an *operator instance*, not a key (e.g., the Kafka source tracks partition offsets). Redistributed with schemes like **even-split** or **union** on rescale.
- **Broadcast state** — a special operator state broadcast to all instances (e.g., a rules/config stream joined against a main stream).

### State backends

| Backend | Where state lives | Best for |
|---|---|---|
| **HashMapStateBackend** | JVM heap (on-heap objects) | Small/medium state, lowest latency, but bounded by heap; risk of GC pressure |
| **EmbeddedRocksDBStateBackend** | Off-heap, on local disk (RocksDB) | **Large state** (10s of GB–TB per task), spills to disk, **incremental checkpoints** |

Checkpoint *storage* (where snapshots are persisted) is separate: typically **S3/HDFS/GCS**. RocksDB + incremental checkpoints is the standard for big stateful jobs.

### Checkpointing (barriers) & savepoints

- **Checkpoint** — Flink's automatic, periodic, **consistent snapshot** of all operator state, enabling exactly-once recovery. Implemented with the **Chandy–Lamport-style asynchronous barrier snapshotting**: the JobManager injects **checkpoint barriers** into the source streams; barriers flow with the data; when an operator has received the barrier on all inputs (**barrier alignment**), it snapshots its state and forwards the barrier. **Unaligned checkpoints** let barriers overtake in-flight buffers to keep checkpoints fast under backpressure.
- **Savepoint** — a **manually triggered**, self-contained snapshot for operations: upgrade the job, change parallelism, migrate state, A/B a new version. Savepoints are owned by the user and never auto-deleted; checkpoints are engine-managed for failure recovery.

### Exactly-once & two-phase-commit sinks

Flink gives **exactly-once *state* semantics** internally via checkpointing. **End-to-end** exactly-once also requires the *sink* to cooperate, via the **Two-Phase Commit (2PC)** protocol implemented by `TwoPhaseCommitSinkFunction` / the unified Sink API:

1. **Pre-commit** — on each checkpoint, the sink writes data to a **staged/transactional** area (e.g., a Kafka transaction, a temp file, a DB transaction) and flushes it, but does **not** make it visible.
2. **Commit** — once the JobManager confirms the checkpoint is complete across the whole job, the sink **commits** the transaction, making data visible atomically.
3. On failure before commit, the pre-commit is **aborted/rolled back** on recovery.

Kafka sink uses transactions (`read_committed` consumers see only committed output); the file sink stages then renames; JDBC uses XA transactions. Where a sink can't do 2PC, aim for **idempotent writes** (upsert on a key) to achieve *effectively* exactly-once.

### CEP (Complex Event Processing)

The **FlinkCEP** library matches **patterns** across event sequences on a stream: "A followed by B within 10 minutes, but not C in between." Used for fraud (login → large transfer → new device), monitoring (3 failed logins then success), and business alerts. Patterns support quantifiers (`times`, `oneOrMore`), conditions, `within` time constraints, and `notFollowedBy`.

### Flink SQL & Table API

- **Table API** — a language-integrated, relational DSL (Java/Python) over dynamic tables.
- **Flink SQL** — ANSI-style SQL on **streaming dynamic tables**, where a query runs *continuously* and its result updates as data arrives. Concepts: `WATERMARK` in DDL, **windowing table-valued functions** (`TUMBLE`, `HOP`, `CUMULATE`), **temporal joins** (join a fact stream to the version-at-event-time of a dimension), **changelog** streams (append vs upsert/retract). This is how most teams write Flink today.

### Connectors

- **Kafka** — the canonical source/sink; exactly-once via transactions; per-partition watermarks.
- **Flink CDC** — connectors (built on **Debezium**) that read the transaction log of MySQL/Postgres/Oracle/MongoDB/SQL Server and produce a **changelog stream** (inserts/updates/deletes). Supports an initial **snapshot + incremental** (log) phase, so you get full history then live changes — ideal for replicating operational DBs into a lakehouse.
- **Lakehouse** — Iceberg, Delta, **Paimon** (a streaming-native lake format from the Flink community) for streaming upserts into tables.
- Others: JDBC, Elasticsearch/OpenSearch, filesystem/S3, Pulsar, Kinesis, HBase, Cassandra.

### Flink vs Spark Structured Streaming vs Kafka Streams

| | **Flink** | **Spark Structured Streaming** | **Kafka Streams** |
|---|---|---|---|
| Form factor | Cluster + JobManager/TaskManager | Cluster (Spark) | **Library** in your app (no cluster) |
| Model | True streaming | Micro-batch (default) | True streaming |
| Latency | ms | 100s ms → s | ms |
| Sources/sinks | Many (Kafka, CDC, files, JDBC, lakehouse) | Many (esp. lakehouse/batch) | **Kafka only** |
| State | Rich, RocksDB, exactly-once | State store, exactly-once | RocksDB, exactly-once (within Kafka) |
| SQL | Flink SQL (streaming) | Spark SQL (unified batch/stream) | ksqlDB (separate product) |
| Best when | Low-latency, big state, CEP, CDC | Unified batch+stream, lakehouse ETL, ML | Kafka-to-Kafka microservices |

---

## Architecture

```
                          ┌──────────────────────────────────────┐
   submit job / savepoint │             JobManager                │
  ───────────────────────►│  ┌───────────┐  ┌──────────────────┐ │
                          │  │ Dispatcher│  │ JobMaster         │ │
                          │  └───────────┘  │  - schedules tasks│ │
                          │  ┌───────────┐  │  - coordinates     │ │
                          │  │ Resource  │  │    checkpoints     │ │
                          │  │ Manager   │  │  - triggers        │ │
                          │  └───────────┘  │    barriers        │ │
                          └────────┬─────────────────┬───────────┘
                                   │ deploy tasks    │ checkpoint acks
              ┌────────────────────┼─────────────────┼────────────────────┐
              ▼                    ▼                                       ▼
   ┌────────────────────┐  ┌────────────────────┐            ┌────────────────────┐
   │   TaskManager 1    │  │   TaskManager 2    │    ...      │   TaskManager N    │
   │  ┌────┐┌────┐┌────┐│  │  ┌────┐┌────┐┌────┐│            │  ┌────┐┌────┐┌────┐│
   │  │slot││slot││slot││  │  │slot││slot││slot││            │  │slot││slot││slot││
   │  └────┘└────┘└────┘│  │  └────┘└────┘└────┘│            │  └────┘└────┘└────┘│
   │  local state (RocksDB) │  local state       │            │  local state       │
   └─────────┬──────────┘  └─────────┬──────────┘            └─────────┬──────────┘
             └──────────────────────►│ persist snapshots ◄─────────────┘
                                     ▼
                          ┌────────────────────┐
                          │  Durable storage   │  (S3 / HDFS / GCS)
                          │  checkpoints +      │
                          │  savepoints         │
                          └────────────────────┘
```

**Components**
- **JobManager** (the coordinator/master): contains the **Dispatcher** (accepts submissions, spins up a JobMaster per job + the web UI), the **ResourceManager** (manages slots across TaskManagers; integrates with YARN/Kubernetes/standalone), and the **JobMaster** (turns the JobGraph into an ExecutionGraph, schedules tasks, and **coordinates checkpoints/barriers**). It is the single point that must be made HA (via ZooKeeper/Kubernetes) to survive failure.
- **TaskManager** (the workers): JVM processes that run the actual operator subtasks. Each offers a fixed number of **task slots**.
- **Task slot** — a unit of resource isolation (memory) on a TaskManager. **Parallelism** = how many parallel instances of an operator run; the number of slots needed is driven by the **max parallelism** in the job (operators can share a slot via slot-sharing groups). Rule of thumb: *total slots ≥ job's max parallelism*.
- **Parallelism** — set globally, per-operator, or as a default; determines throughput and how keyed state is partitioned (via **key groups**, which cap the **max parallelism** for rescaling).

**Dataflow.** A program becomes a **StreamGraph → JobGraph** (with operator chaining to reduce serialization) → **ExecutionGraph** (parallel subtasks). Operators exchange data via **forwarding** (same partition), **hash/keyBy** (repartition by key), **rebalance/broadcast**, etc.

**Backpressure.** Flink uses **credit-based flow control**: a downstream task advertises how much buffer credit it has; upstream only sends what there's room for. If a downstream operator is slow, credits dry up and the slowdown **propagates upstream naturally**, eventually throttling the source — no data loss, no unbounded buffering. The web UI shows per-operator **backpressure** and **busy** ratios; sustained backpressure points to the true bottleneck operator (often a slow sink, skewed key, or under-parallelized stage). Fixes: increase parallelism of the bottleneck, address **data skew** in `keyBy`, speed up the sink, or enable unaligned checkpoints so backpressure doesn't stall snapshots.

---

## Hands-on / Code

### 1) DataStream API (Java) — event-time windowed word count with watermarks

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.enableCheckpointing(60_000);                 // exactly-once checkpoint every 60s
env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
env.setStateBackend(new EmbeddedRocksDBStateBackend(true)); // incremental checkpoints

KafkaSource<Event> source = KafkaSource.<Event>builder()
    .setBootstrapServers("kafka:9092")
    .setTopics("clicks")
    .setGroupId("flink-clicks")
    .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
    .setValueOnlyDeserializer(new EventDeserializer())
    .build();

WatermarkStrategy<Event> wm = WatermarkStrategy
    .<Event>forBoundedOutOfOrderness(Duration.ofSeconds(5))   // allow 5s out-of-order
    .withTimestampAssigner((e, ts) -> e.eventTimeMillis)
    .withIdleness(Duration.ofSeconds(30));                     // skip idle partitions

DataStream<Event> events = env.fromSource(source, wm, "clicks");

OutputTag<Event> lateTag = new OutputTag<>("late") {};

SingleOutputStreamOperator<Result> counts = events
    .keyBy(e -> e.userId)
    .window(TumblingEventTimeWindows.of(Time.minutes(1)))
    .allowedLateness(Time.seconds(30))            // keep window 30s past watermark
    .sideOutputLateData(lateTag)                  // route very-late events aside
    .aggregate(new CountAgg());

counts.getSideOutput(lateTag).sinkTo(deadLetterSink);   // handle late data separately
counts.sinkTo(resultSink);

env.execute("event-time-click-counts");
```

### 2) Keyed state — dedup / fraud flag with `ValueState`

```java
public class FraudDetector extends KeyedProcessFunction<Long, Txn, Alert> {
    private transient ValueState<Boolean> sawSmall;   // saw a small txn recently?

    @Override public void open(Configuration c) {
        ValueStateDescriptor<Boolean> d =
            new ValueStateDescriptor<>("sawSmall", Types.BOOLEAN);
        sawSmall = getRuntimeContext().getState(d);
    }

    @Override public void processElement(Txn t, Context ctx, Collector<Alert> out) throws Exception {
        Boolean flag = sawSmall.value();
        if (Boolean.TRUE.equals(flag) && t.amount > 500) {
            out.collect(new Alert(t.accountId, "small-then-large"));
        }
        if (t.amount < 1) {                       // small "probe" transaction
            sawSmall.update(true);
            ctx.timerService().registerEventTimeTimer(t.ts + 60_000); // expire in 1 min
        }
    }

    @Override public void onTimer(long ts, OnTimerContext ctx, Collector<Alert> out) throws Exception {
        sawSmall.clear();                          // clean up state to bound size
    }
}
```

### 3) FlinkCEP — pattern: 3 failed logins then a success within 5 min

```java
Pattern<LoginEvent, ?> pattern = Pattern.<LoginEvent>begin("fails")
    .where(SimpleCondition.of(e -> !e.success))
    .times(3).consecutive()
    .next("success").where(SimpleCondition.of(e -> e.success))
    .within(Time.minutes(5));

PatternStream<LoginEvent> ps = CEP.pattern(logins.keyBy(e -> e.userId), pattern);
DataStream<Alert> alerts = ps.select(m ->
    new Alert(m.get("success").get(0).userId, "suspicious-login-burst"));
```

### 4) Flink SQL — tumbling window aggregation with event time

```sql
-- Source table backed by Kafka, with event-time watermark in the DDL
CREATE TABLE clicks (
  user_id   BIGINT,
  url       STRING,
  event_ts  TIMESTAMP(3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND   -- 5s out-of-orderness
) WITH (
  'connector' = 'kafka',
  'topic'     = 'clicks',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format'    = 'json',
  'scan.startup.mode' = 'earliest-offset'
);

-- Continuous per-minute counts using a windowing TVF
SELECT
  user_id,
  window_start,
  window_end,
  COUNT(*) AS clicks
FROM TABLE(
  TUMBLE(TABLE clicks, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE))
GROUP BY user_id, window_start, window_end;
```

### 5) Flink SQL — CDC from MySQL, upsert into an Iceberg/Paimon sink

```sql
-- Read the MySQL binlog as a changelog stream (Flink CDC / Debezium under the hood)
CREATE TABLE orders_cdc (
  order_id  BIGINT,
  status    STRING,
  amount    DECIMAL(10,2),
  updated_at TIMESTAMP(3),
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname'  = 'mysql', 'port' = '3306',
  'username'  = 'flink', 'password' = '***',
  'database-name' = 'shop', 'table-name' = 'orders'
);

-- Upsert sink: inserts/updates/deletes from the changelog land in the lake table
CREATE TABLE orders_lake (
  order_id  BIGINT,
  status    STRING,
  amount    DECIMAL(10,2),
  updated_at TIMESTAMP(3),
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH ('connector' = 'paimon', 'path' = 's3://lake/orders');

INSERT INTO orders_lake SELECT * FROM orders_cdc;   -- live replication + enrichment
```

### 6) Operations — savepoints (CLI)

```bash
# Trigger a savepoint, then stop the job atomically (safe upgrade)
flink stop --savepointPath s3://flink/savepoints <jobId>

# Redeploy a new jar/version, resuming exactly from the savepoint
flink run --fromSavepoint s3://flink/savepoints/savepoint-abcd \
          --allowNonRestoredState my-job-v2.jar

# List running jobs
flink list
```

---

## Q&A

### Basic

**Q: What is Apache Flink and what makes it "stream-first"?**
A: Flink is a distributed engine for **stateful stream processing**. "Stream-first" means the streaming dataflow is the core abstraction and processes records **one at a time as they arrive** (not in scheduled micro-batches). Batch is modeled as a bounded stream. This yields **millisecond latency** and native **event-time** semantics.

**Q: How does true streaming differ from Spark's micro-batch?**
A: Spark Structured Streaming (by default) collects records into small **batches** triggered on an interval and runs a job per batch — latency is bounded by the batch interval (100s of ms to seconds). Flink runs **continuous operators** that emit results as soon as watermarks/records allow, achieving lower and more consistent latency, with per-record event-time handling.

**Q: What are the three notions of time?**
A: **Event time** (when the event happened, embedded in the data — deterministic/reproducible), **ingestion time** (when it entered Flink), and **processing time** (wall-clock when processed — lowest latency but non-deterministic). Event time is preferred for correctness.

**Q: What is a watermark?**
A: A marker flowing in the stream that says "event time has advanced to T; don't expect events older than T." It lets Flink decide **when a window is complete** even though events arrive out of order.

**Q: Name the window types.**
A: **Tumbling** (fixed, non-overlapping), **sliding/hopping** (fixed size, overlapping by a slide), **session** (gap-based, closes after inactivity), and **global** (one per key, needs a custom trigger).

**Q: What is a checkpoint?**
A: An automatic, periodic, **consistent snapshot** of all operator state persisted to durable storage, enabling the job to **recover exactly-once** after a failure by restoring state and rewinding source offsets.

**Q: JobManager vs TaskManager?**
A: The **JobManager** is the coordinator (schedules tasks, manages resources, coordinates checkpoints); **TaskManagers** are the workers that run operator subtasks in **task slots** and hold local state.

### Intermediate

**Q: How do checkpoints actually work (barriers)?**
A: The JobManager injects **checkpoint barriers** into source streams. Barriers flow with the data; when an operator receives the barrier on **all** input channels (**barrier alignment**), it snapshots its state asynchronously and forwards the barrier downstream. When all operators ack, the checkpoint is complete. **Unaligned checkpoints** let barriers overtake buffered data to stay fast under backpressure. This is asynchronous barrier snapshotting (a Chandy–Lamport variant).

**Q: Checkpoint vs savepoint?**
A: **Checkpoints** are engine-managed, periodic, and optimized for fast **failure recovery** (can be incremental; auto-deleted). **Savepoints** are **user-triggered**, self-contained, and meant for **operations** — upgrades, rescaling, state migration, version A/B — and are never auto-deleted.

**Q: Keyed state vs operator state?**
A: **Keyed state** is scoped per key after `keyBy` (`ValueState`, `MapState`, etc.) and is automatically re-partitioned on rescale via key groups — used for aggregations/joins/dedup. **Operator state** is scoped per operator instance (e.g., Kafka offsets) and redistributed by schemes like even-split or union. **Broadcast state** shares config/rules to all instances.

**Q: HashMap vs RocksDB state backend — when to choose which?**
A: **HashMapStateBackend** keeps state as objects on the **JVM heap** — fastest access but limited by heap and prone to GC pressure; good for small/medium state. **EmbeddedRocksDBStateBackend** keeps state **off-heap on local disk**, so it scales to very large state (GB–TB) and supports **incremental checkpoints**, at the cost of per-access serialization. Big stateful jobs use RocksDB.

**Q: How does Flink handle late data?**
A: Late = timestamp below the current watermark. By default late events are **dropped**. You can grant **allowed lateness** (keep window state longer so late events re-fire/refine the result) and/or route dropped events to a **side output** for a dead-letter path.

**Q: What is backpressure and how does Flink manage it?**
A: Backpressure is downstream operators being unable to keep up. Flink uses **credit-based flow control**: downstream advertises available buffer credit; upstream sends only what fits. Slowness propagates upstream and ultimately throttles the source — no data loss. The web UI's backpressure/busy metrics reveal the bottleneck operator.

**Q: What's the difference between parallelism and slots?**
A: **Parallelism** is how many parallel instances of operators run; a **task slot** is a resource unit on a TaskManager. With slot sharing, one slot can host one subtask from each operator of a pipeline, so you need roughly **as many slots as the job's max operator parallelism**.

### Advanced

**Q: How does Flink achieve end-to-end exactly-once?**
A: Internally, checkpoints give exactly-once **state**. End-to-end also needs a **transactional sink** using **two-phase commit**: on each checkpoint the sink **pre-commits** (writes to a staged/transactional area), and only after the checkpoint completes across the whole job does it **commit** (make data visible). On failure it **aborts** the pending transaction on recovery. Kafka uses transactions, files stage-then-rename, JDBC uses XA. Non-2PC sinks approximate exactly-once via **idempotent upserts**.

**Q: Explain the two-phase-commit sink lifecycle.**
A: `beginTransaction` (start a txn per checkpoint) → `preCommit` (flush staged data on checkpoint barrier) → `commit` (on `notifyCheckpointComplete`, make visible) → `abort` (roll back pending txns after a restore). The `TwoPhaseCommitSinkFunction` / unified Sink `Committer`+`GlobalCommitter` implement this.

**Q: How does keyed state rescale when you change parallelism?**
A: Keyed state is hashed into a fixed number of **key groups** (bounded by **max parallelism**, set at job creation). On rescale, whole key groups are reassigned to the new subtasks and reloaded from the checkpoint/savepoint — that's why you must set an adequate `maxParallelism` up front; it can't be changed without a state migration.

**Q: What are unaligned checkpoints and when do you use them?**
A: With **aligned** checkpoints, an operator waits for the barrier on all inputs before snapshotting — under heavy backpressure this alignment stalls and checkpoints time out. **Unaligned** checkpoints snapshot **in-flight buffers** along with state so the barrier can overtake queued data, keeping checkpoint duration bounded under backpressure, at the cost of larger checkpoint size.

**Q: How do temporal joins work in Flink SQL?**
A: A **temporal (versioned) join** joins each fact-stream row to the version of a dimension table **as of the fact's event time** (e.g., convert an order using the FX rate that was valid when the order occurred). It relies on a **versioned table** (primary key + event-time watermark) so Flink can look up the correct historical version, avoiding the "current value" skew of a regular lookup join.

**Q: How does Flink CDC deliver a full-then-incremental stream?**
A: Flink CDC (built on **Debezium**) first performs a consistent **snapshot** of the source table, then switches to reading the database **transaction log** (binlog/WAL) for ongoing inserts/updates/deletes, emitting a **changelog** stream. The newer **incremental snapshot** algorithm chunks the snapshot and runs it in parallel **without locking** the source, then seamlessly hands off to the log phase — giving history + live changes with exactly-once.

### Scenario-based

**Q: Your streaming job's checkpoints are timing out under load. What do you investigate?**
A: Check the web UI for **backpressure** to find the bottleneck operator; look at checkpoint duration breakdown (alignment vs async). Likely causes: an operator can't keep up so barrier **alignment** stalls → enable **unaligned checkpoints** and/or increase the bottleneck's **parallelism**; **data skew** in a `keyBy` (a hot key) → re-key/salt; slow **sink** → parallelize or batch it; huge state → switch to **RocksDB with incremental checkpoints**; raise the checkpoint timeout only as a last resort.

**Q: Results are wrong/duplicated after a job restart. How do you reason about it?**
A: Confirm **checkpointing is enabled** and in **EXACTLY_ONCE** mode. Duplicates on output usually mean the **sink isn't transactional** — either use a **2PC** sink (Kafka transactions, file stage-rename) or make writes **idempotent upserts** keyed by a business key. Verify the source supports offset rewind (Kafka does). If reading uncommitted Kafka output downstream, set consumers to `read_committed`.

**Q: You need to upgrade a stateful job to a new version with a schema change. Walk through it.**
A: Trigger a **savepoint** and `stop` the job. Ensure state schema evolution is compatible (Flink supports POJO/Avro schema evolution; assign stable **operator UIDs** so state maps correctly). Deploy the new jar with `--fromSavepoint`, using `--allowNonRestoredState` if you removed operators. Test on a staging cluster first; keep the savepoint as a rollback point.

**Q: When would you pick Kafka Streams or Spark over Flink?**
A: **Kafka Streams** if the workload is a lightweight **Kafka-in/Kafka-out microservice** and you don't want to run a separate cluster (it's a library). **Spark Structured Streaming** if you want a **unified batch + streaming** engine, are already invested in Spark/lakehouse ETL and ML, and second-level latency is acceptable. **Flink** for the lowest latency, large keyed state, CEP, and streaming CDC.

---

## Real-World Scenarios

### 1) Real-time fraud scoring (Kafka → Flink → Kafka/Redis)
**Problem.** A payments platform must flag suspicious transactions **within ~100 ms** — e.g., a tiny "probe" charge followed by a large charge on the same card, or 3 failed logins then a success — and never miss or double-count during failures.
**Solution.** Ingest `transactions` and `logins` from **Kafka** with per-partition watermarks. Use **FlinkCEP** for the pattern rules and **`KeyedProcessFunction` + `ValueState` + event-time timers** for stateful heuristics with automatic state expiry. Enable **checkpointing (EXACTLY_ONCE)** on **RocksDB (incremental)**. Emit alerts to a Kafka `alerts` topic via a **transactional (2PC) Kafka sink** and push a feature to **Redis** (idempotent upsert) for the online model. Downstream consumers use `read_committed`. Broadcast a **rules stream** so analysts can update thresholds without redeploying.
**Stack:** Kafka, Flink (CEP + DataStream), RocksDB, Redis.

### 2) Streaming CDC replication into a lakehouse (MySQL → Flink CDC → Paimon/Iceberg)
**Problem.** Analysts need a near-real-time replica of operational MySQL tables in the lake for the warehouse/BI to query, including deletes, without nightly full dumps.
**Solution.** Use **Flink CDC (mysql-cdc)** to take a non-locking **incremental snapshot**, then tail the **binlog** as a changelog. Write **upserts/deletes** into **Paimon/Iceberg** tables via an upsert sink (primary key), with checkpoints giving exactly-once. **dbt/Snowflake or Spark** then run downstream historical models on the same tables. Result: a continuously fresh bronze layer with full history plus live changes.
**Stack:** MySQL, Flink CDC (Debezium), Paimon/Iceberg, dbt/Snowflake.

### 3) Sessionization & real-time product metrics (Kafka → Flink SQL → ClickHouse)
**Problem.** Product wants **live** funnel and session metrics (sessions defined by 30-min inactivity), tolerant of out-of-order mobile events, feeding a sub-second dashboard.
**Solution.** Define a **Flink SQL** source table on Kafka with a `WATERMARK` for 10s out-of-orderness. Use **session windows** (`SESSION` / `keyBy` + session assigner) for sessions and **CUMULATE** windows for running funnel counts. Set **allowed lateness** and a **side output** for very-late events. Sink aggregates to **ClickHouse/Pinot** for the dashboard. Airflow orchestrates the *batch* backfill of the same metrics from the lake for reconciliation (lambda-style parity).
**Stack:** Kafka, Flink SQL, ClickHouse/Pinot, Airflow.

### 4) Real-time ML feature pipeline with temporal enrichment
**Problem.** An online model needs features that join a click stream to slowly-changing dimension data **as of event time** (e.g., the user's plan tier at the moment of the event), delivered with exactly-once to an online store.
**Solution.** Maintain a **versioned dimension table** (CDC from the users DB) and use a **temporal join** in Flink SQL to enrich each event with the correct historical dimension version. Compute rolling features with **sliding windows**. Write to an **online feature store** (Redis/DynamoDB) with idempotent upserts and mirror to the **offline store** (Iceberg) for training/serving parity. Checkpoints on RocksDB guarantee no lost/duplicated features.
**Stack:** Flink SQL (temporal join + CDC), Kafka, Redis/DynamoDB, Iceberg.

---

## Cheat Sheet

**Mental model:** stream = first-class; batch = bounded stream. Correctness = **event time + watermarks + state + checkpoints**.

- **Time:** event (deterministic, use this) · ingestion · processing (fastest, non-deterministic).
- **Watermark:** "event time reached T." Late = below watermark → dropped unless **allowedLateness** / **side output**.
- **Windows:** Tumbling (fixed) · Sliding/Hop (overlap) · Session (gap) · Global (custom trigger).
- **State:** keyed (per key, `ValueState`/`MapState`, rescales via key groups) · operator (per instance, e.g., offsets) · broadcast (rules/config).
- **State backends:** HashMap (heap, small/fast) · **RocksDB** (disk, huge state, **incremental checkpoints**).
- **Checkpoint** = auto snapshot for recovery (barriers; **unaligned** under backpressure). **Savepoint** = manual, for upgrades/rescale.
- **Exactly-once end-to-end** = checkpoints + **two-phase-commit sink** (pre-commit on checkpoint → commit on complete) *or* idempotent upserts.
- **Cluster:** JobManager (Dispatcher + ResourceManager + JobMaster/checkpoint coordinator) · TaskManagers (slots run subtasks, hold local state).
- **Parallelism** ≈ needed **slots** (with slot sharing). Set **maxParallelism** for future rescaling.
- **Backpressure:** credit-based; propagates upstream; find the bottleneck in the UI (busy/backpressured %).
- **CEP:** `Pattern.begin(...).where(...).times(n).next(...).within(...)` for sequence detection.
- **Flink SQL:** `WATERMARK` in DDL · `TUMBLE/HOP/CUMULATE` TVFs · **temporal joins** · changelog (append vs upsert/retract).
- **Connectors:** Kafka (2PC exactly-once) · **Flink CDC** (Debezium: snapshot + binlog) · Iceberg/Paimon/Delta · JDBC/ES/Pulsar/Kinesis.
- **Ops CLI:** `flink stop --savepointPath …` · `flink run --fromSavepoint … [--allowNonRestoredState]` · always assign stable **operator UIDs**.
- **Choose:** Flink (low-latency, big state, CEP, CDC) · Spark SS (unified batch+stream, lakehouse, ML) · Kafka Streams (Kafka-only library microservice).
