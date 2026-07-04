# Change Data Capture (Debezium) — Complete Study Guide

## Overview

**Change Data Capture (CDC)** is the practice of detecting row-level changes — inserts, updates, and deletes — in a source database *as they happen* and delivering them downstream as an ordered stream of change events.

**The problem it solves.** Traditional ingestion re-queries the source on a schedule (e.g., Apache Sqoop, or a JDBC poll on `updated_at`). That approach:
- puts heavy read load on the OLTP database,
- has minutes-to-hours latency,
- cannot reliably detect **deletes** (a deleted row just disappears), and
- cannot distinguish an update from an insert or see intermediate values.

CDC instead reads the database's own **transaction log** — the write-ahead / redo / replication log the DB already maintains for durability and replication. This yields **sub-second latency**, **negligible source overhead**, and a **complete, delete-aware change history**.

**Where it sits in a modern data platform.** CDC lives at the **ingestion / integration** layer. It turns a database into a **stream of change events** on Kafka (or Kinesis/Pulsar/Pub/Sub), which then feeds:
- lakehouse/warehouse sync (Delta, Iceberg, Snowflake, BigQuery),
- event-driven microservices,
- caches and search indexes,
- real-time analytics engines (Flink, Kafka Streams, Materialize).

**Debezium** is the de-facto open-source, log-based CDC platform. It ships **source connectors** (MySQL, Postgres, MongoDB, Oracle, SQL Server, Db2, Cassandra, Vitess, Spanner) that run on **Kafka Connect**.

**When to use CDC**
- Keeping a warehouse / search index / read replica in near-real-time sync.
- Cache invalidation on data change.
- Reliable domain events from microservices (outbox pattern).
- Feeding streaming analytics that need fresh, ordered, delete-aware inputs.

**When to avoid / weigh cost**
- The source DB cannot expose a transaction log.
- You only need a one-off or nightly full copy of a tiny lookup table (batch is simpler).
- The team can't operate Kafka Connect and its topics.
- You need strict global ordering across many tables/shards (CDC is ordered *per key/partition*, not globally).

---

## Core Concepts

### Batch import vs CDC

| Aspect | Batch import (Sqoop / JDBC poll) | Change Data Capture (Debezium) |
|---|---|---|
| Mechanism | Re-query the table | Read the transaction log |
| Latency | Minutes → hours | Sub-second |
| Source load | High (full/incremental scans) | Very low (log reader) |
| Captures deletes? | No (query-based) | **Yes** |
| Update vs insert | Ambiguous | Explicit (`op`) |
| Change history | Lost | Full ordered log |
| Best for | One-off / nightly bulk | Continuous sync, events |

### Three CDC approaches

| Approach | How | Captures deletes | Overhead | Notes |
|---|---|---|---|---|
| **Log-based** | Tail WAL / binlog / redo log | Yes | Low | Best; needs log access (Debezium) |
| **Query-based** | Poll `WHERE updated_at > :last` | **No** | Medium (query load) | Simple, DB-agnostic; misses deletes & intermediate states |
| **Trigger-based** | DB triggers write to audit table | Yes | High (double writes) | Couples to schema, hard to maintain |

### The change-event envelope

Every Debezium event **value** shares a consistent structure:

| Field | Meaning |
|---|---|
| `op` | `c` create, `u` update, `d` delete, `r` snapshot read, `t` truncate |
| `before` | Row state before the change (null on insert) |
| `after` | Row state after the change (null on delete) |
| `source` | Metadata: db, table, log position (LSN/SCN/offset), txId, `ts_ms`, snapshot flag |
| `ts_ms` | When the connector processed the event (`source.ts_ms` = DB commit time) |

The message **key** is the table's **primary key** — essential for Kafka log compaction and downstream upserts.

### Connector source protocols

| Database | Mechanism | Key requirement |
|---|---|---|
| MySQL / MariaDB | binlog | `binlog_format=ROW`, `log_bin` on, `REPLICATION SLAVE/CLIENT` grants |
| PostgreSQL | logical decoding of WAL (`pgoutput`) | `wal_level=logical`, replication slot |
| MongoDB | oplog / change streams | replica set |
| Oracle | LogMiner (or XStream) | supplemental logging |
| SQL Server | CDC tables / capture jobs | SQL Server Agent |

### Delivery semantics

| Guarantee | Meaning | In practice |
|---|---|---|
| At-least-once (default) | May re-emit events after a crash | Consumers upsert idempotently by PK, keeping highest LSN |
| Exactly-once | No duplicates end-to-end | Kafka Connect EOS for capable source connectors; used less often |

---

## Architecture

Debezium connectors are **plugins hosted by Kafka Connect** — they are not a standalone service.

```
   ┌─────────────┐    reads log      ┌──────────────────┐        one topic per table
   │   MySQL     │ ── binlog ──────► │                  │ ─────► server.db.orders
   │   binlog    │                   │   Debezium       │ ─────► server.db.customers
   └─────────────┘                   │   connector      │
   ┌─────────────┐    logical        │  (on Kafka       │        ┌───────────────┐
   │  Postgres   │ ── decoding ────► │   Connect)       │        │     Kafka     │
   │    WAL      │    (pgoutput)     │                  │        └───────┬───────┘
   └─────────────┘                   │  • converters    │                │
   ┌─────────────┐                   │  • SMTs          │                ▼
   │  MongoDB    │ ── oplog ───────► │  • offsets       │        ┌───────────────┐
   │   oplog     │                   │  • schema history│        │  Sink connector│
   └─────────────┘                   └──────────────────┘        │  → Delta /     │
                                                                 │    Iceberg /   │
   Schema Registry ◄── Avro schemas registered by connector      │    Snowflake   │
                                                                 └───────┬───────┘
                                                                         ▼
                                                            MERGE / upsert keyed on PK
```

**Components**
- **Kafka Connect** — distributed runtime: config, REST API, offset management, scaling, converters, single-message transforms (SMTs).
- **Debezium connector** — reads one DB's log, emits change events (one topic per table).
- **Converters** — JSON / **Avro** / Protobuf serialization; Avro pairs with **Schema Registry** (compact, versioned).
- **Offset & schema-history topics** — persist log position and captured DDL so restarts resume exactly.
- **Debezium Server / Engine** — embedded alternative to sink into Kinesis / Pulsar / Pub/Sub without Kafka.

**Two connector phases**
1. **Initial snapshot** — a consistent full copy of the selected tables, each row emitted as an `op:'r'` read, plus the log position at snapshot start. **Incremental snapshots** (signal + watermark windows) run *concurrently with streaming* and are resumable — the modern default for large backfills.
2. **Streaming** — tail the log from that position, emitting `c`/`u`/`d` events for every subsequent change.

---

## Hands-on / Code

### 1. Register a Debezium MySQL connector (Kafka Connect REST API)

```bash
curl -X POST http://connect:8083/connectors -H 'Content-Type: application/json' -d @- <<'JSON'
{
  "name": "inventory-mysql-connector",
  "config": {
    "connector.class": "io.debezium.connector.mysql.MySqlConnector",
    "database.hostname": "mysql",
    "database.port": "3306",
    "database.user": "debezium",
    "database.password": "dbz",
    "database.server.id": "184054",
    "topic.prefix": "dbserver1",
    "database.include.list": "inventory",
    "table.include.list": "inventory.customers,inventory.orders",
    "schema.history.internal.kafka.bootstrap.servers": "kafka:9092",
    "schema.history.internal.kafka.topic": "schema-changes.inventory",
    "snapshot.mode": "initial",
    "tombstones.on.delete": "true",

    "key.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "key.converter.schema.registry.url": "http://schema-registry:8081",
    "value.converter.schema.registry.url": "http://schema-registry:8081",

    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    "transforms.unwrap.delete.handling.mode": "rewrite",
    "transforms.unwrap.add.fields": "op,source.ts_ms,source.lsn"
  }
}
JSON
```

### 2. A sample change event (UPDATE, before the `unwrap` SMT)

```json
{
  "schema": { "...": "envelope schema id via Schema Registry" },
  "payload": {
    "op": "u",
    "ts_ms": 1720051200123,
    "before": {
      "id": 1004,
      "first_name": "Anne",
      "last_name": "Kretchmar",
      "email": "annek@noanswer.org"
    },
    "after": {
      "id": 1004,
      "first_name": "Anne",
      "last_name": "Kretchmar",
      "email": "anne.k@example.com"
    },
    "source": {
      "version": "2.6.0.Final",
      "connector": "mysql",
      "name": "dbserver1",
      "ts_ms": 1720051200000,
      "db": "inventory",
      "table": "customers",
      "server_id": 184054,
      "file": "mysql-bin.000003",
      "pos": 4718,
      "row": 0,
      "snapshot": "false"
    }
  }
}
```

The matching **key** is `{"id": 1004}`. A **delete** would have `op:'d'`, a populated `before`, `after:null`, followed by a **tombstone** message (key `{"id":1004}`, value `null`).

### 3. Postgres source setup

```sql
-- postgresql.conf
ALTER SYSTEM SET wal_level = logical;   -- requires restart
-- grant replication
CREATE ROLE debezium WITH REPLICATION LOGIN PASSWORD 'dbz';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;
-- monitor the slot Debezium creates (it retains WAL until consumed!)
SELECT slot_name, active, restart_lsn FROM pg_replication_slots;
```

### 4. Transactional outbox — atomic DB write + event

```sql
BEGIN;
  INSERT INTO orders(id, customer_id, total) VALUES (:id, :cust, :total);
  INSERT INTO outbox(id, aggregate_type, aggregate_id, type, payload)
  VALUES (gen_random_uuid(), 'Order', :id, 'OrderPlaced', :json_payload);
COMMIT;   -- Debezium + EventRouter SMT publishes the event iff this commits
```

```json
"transforms": "outbox",
"transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
"transforms.outbox.route.by.field": "aggregate_type",
"transforms.outbox.table.field.event.key": "aggregate_id",
"transforms.outbox.table.field.event.payload": "payload"
```

### 5. Sink CDC into a lakehouse with idempotent MERGE

```sql
MERGE INTO dim_customer t
USING (
  SELECT * FROM (
    SELECT after.*, op, source_lsn,
           ROW_NUMBER() OVER (PARTITION BY after.id ORDER BY source_lsn DESC) rn
    FROM cdc_customer
  ) WHERE rn = 1            -- keep only the latest change per key
) s
ON t.id = s.id
WHEN MATCHED AND s.op = 'd' THEN DELETE
WHEN MATCHED               THEN UPDATE SET *
WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT *;
```

### 6. Databricks Delta Live Tables — declarative CDC apply

```python
import dlt
dlt.create_streaming_table("customers")
dlt.apply_changes(
    target="customers",
    source="cdc_customers",
    keys=["id"],
    sequence_by="source_lsn",         # order by log position
    apply_as_deletes="op = 'd'",
    except_column_list=["op", "source_lsn"])
```

---

## Q&A

### Basic

**Q: What is Change Data Capture?**
A: A pattern that captures row-level changes (inserts/updates/deletes) in a source database as they happen and streams them downstream as ordered change events in near real time.

**Q: How does CDC differ from a batch import like Sqoop?**
A: Sqoop re-queries the table over JDBC — high DB load, minutes-to-hours latency, and it can't reliably capture deletes or tell updates from inserts. CDC reads the transaction log, so it captures every change (including deletes) with sub-second latency and negligible source overhead.

**Q: What is Debezium?**
A: An open-source distributed platform for log-based CDC that provides source connectors (MySQL, Postgres, MongoDB, Oracle, and more) running on Kafka Connect, emitting change events to Kafka topics.

**Q: Name the fields in a Debezium change event.**
A: `op` (c/u/d/r/t), `before`, `after`, `source` (db/table/LSN/txId/ts_ms), and `ts_ms`. The key is the table's primary key.

**Q: What are the two connector phases?**
A: An initial snapshot (consistent full copy, emitted as `op:'r'` reads) followed by streaming (tailing the log from the recorded position for live c/u/d events).

### Intermediate

**Q: Compare log-based, query-based, and trigger-based CDC.**
A: Log-based tails the transaction log (captures deletes, low overhead, ordered — needs log access). Query-based polls an `updated_at` column (simple and DB-agnostic but misses deletes and intermediate states, adds query load). Trigger-based writes to an audit table via triggers (captures deletes but doubles writes and couples to the schema).

**Q: How does the Postgres connector work under the hood?**
A: It uses logical decoding — Postgres decodes the WAL through the `pgoutput` plugin exposed via a replication slot. Requires `wal_level=logical`. The slot retains WAL until Debezium consumes it, so a stalled connector can grow disk and must be monitored.

**Q: How are deletes represented, and what is a tombstone?**
A: A delete emits `op:'d'` with a populated `before` and null `after`. With `tombstones.on.delete=true` (default), a second message follows with the same key and null value — the tombstone — which tells Kafka log compaction to physically remove that key.

**Q: What is the ExtractNewRecordState SMT and why use it?**
A: A single-message transform that unwraps the nested envelope into a flat `after` row (optionally adding `op`, `ts_ms`, `lsn` columns) and handles deletes. JDBC and warehouse sinks expect flat rows, so it's almost always applied.

**Q: How does Debezium handle schema changes?**
A: Each event carries a schema; with Avro/Protobuf the schema is registered in a Schema Registry and referenced by id. Compatibility rules (BACKWARD by default) let consumers survive added columns. DDL is stored in a schema-history topic (MySQL/Oracle) and surfaced on a schema-change topic.

**Q: What is an incremental snapshot and when do you use it?**
A: A signal-triggered, watermark-based snapshot that runs concurrently with streaming and is resumable — used to backfill a large table without blocking, or to add a newly-included table to a running connector.

**Q: What delivery semantics does Debezium provide?**
A: At-least-once by default (duplicates possible after a crash). Kafka Connect supports exactly-once for capable source connectors, but most pipelines instead rely on idempotent upserts keyed on the PK.

### Advanced

**Q: Explain the transactional outbox pattern and the dual-write problem.**
A: A service that must update its DB and publish an event faces the dual-write problem — the two operations can partially fail, leaving systems inconsistent. The outbox pattern writes the business row and an outbox row in the *same local transaction*. Debezium captures the outbox table and the EventRouter SMT routes each row to the correct topic keyed by aggregate id. The event is published iff the transaction committed — atomic messaging with no distributed transaction.

**Q: How do you guarantee correctness when applying an at-least-once CDC stream into a warehouse?**
A: Make the sink idempotent: MERGE/upsert keyed on the PK, and within each key keep only the change with the highest log position (LSN/SCN/offset). Apply deletes on `op='d'`. Ordering by LSN per key ensures duplicate or out-of-order replays can't resurrect a deleted row or overwrite newer data.

**Q: A Postgres replication slot is filling the disk. What's happening and how do you fix it?**
A: The slot retains WAL until Debezium confirms consumption (`restart_lsn`). A stopped/slow/lagging connector accumulates WAL. Fixes: restore consumption; monitor `pg_replication_slots` with lag alerts; set `heartbeat.interval.ms` so low-traffic DBs still advance the LSN; drop orphaned slots from decommissioned connectors.

**Q: Why does Debezium include the LSN/SCN/binlog offset in every event?**
A: It's a strictly monotonic ordering token for the source log. Sinks use it to order and dedupe per key, to resume after restart, and to reason about lag. Being monotonic, upsert-keep-highest is a correct, idempotent way to collapse an at-least-once stream.

**Q: How does Debezium preserve ordering, and what are its limits?**
A: Ordering is per Kafka partition; with the PK as key, all changes for a row stay ordered in one partition. Global ordering across tables/shards is NOT guaranteed. For cross-table transactional order, use Debezium's transaction-metadata topic to correlate events by txId.

### Scenario-based

**Q: Your nightly Sqoop job to Snowflake takes 3 hours, hammers OLTP MySQL, and leaves analysts a day stale. Replace it.**
A: Enable ROW binlog on MySQL; run the Debezium MySQL connector (snapshot → stream) with Avro + Schema Registry and ExtractNewRecordState. Land events via the Snowflake Kafka Connector into a raw table; a Stream + Task runs MERGE keyed on PK to maintain current-state tables. Sub-minute freshness, near-zero OLTP load, deletes captured.

**Q: An order service must reliably publish OrderPlaced; sometimes DB commits but Kafka publish fails.**
A: Use the outbox pattern — INSERT the order and an outbox row in one transaction; run Debezium with EventRouter to publish each outbox row to the Order topic keyed by aggregate_id. The event is published exactly when the order commits.

**Q: A product page from Redis shows stale prices for 5 minutes after a Postgres update.**
A: Drive cache invalidation from CDC. Deploy the Debezium Postgres connector; a small consumer evicts/refreshes `product:{id}` in Redis on any u/d event — millisecond freshness, deletes handled via `op='d'`.

---

## Real-World Scenarios

### 1. Retire the nightly Sqoop-to-Snowflake job
**Problem:** A 3-hour nightly Sqoop import overloads OLTP MySQL, leaves analysts a full day stale, and never propagates deletes.
**Solution:** Enable `binlog_format=ROW`. Deploy the Debezium MySQL connector on Kafka Connect (initial snapshot → streaming) with Avro + Schema Registry and the `ExtractNewRecordState` SMT. Land events via the Snowflake Kafka Connector (or Snowpipe Streaming) into a raw table; a Snowflake **Stream + Task** runs a PK-keyed `MERGE` to keep current-state tables. Result: sub-minute freshness, negligible OLTP load, deletes captured.
**Stack:** Debezium · Kafka Connect · Schema Registry · Snowflake · Snowpipe Streaming

### 2. Reliable domain events via the outbox pattern
**Problem:** An order microservice must publish `OrderPlaced` whenever it saves an order, but a plain dual write to DB + Kafka is not atomic.
**Solution:** Write the order and an outbox row in one local transaction. Debezium captures the outbox table; the `EventRouter` SMT routes each row to the Order topic keyed by aggregate id. The event is published iff the transaction commits — no distributed transaction, no lost/phantom events.
**Stack:** Debezium · EventRouter SMT · Kafka · PostgreSQL · Microservices

### 3. Real-time fraud analytics with Flink
**Problem:** Fraud scoring must join live transactions and account state (both in Postgres) with second-level freshness; a batch join is far too slow.
**Solution:** Capture both tables with Debezium into Kafka topics keyed by PK. Flink SQL materializes each as an upserting dynamic table and performs temporal joins to enrich transactions with the latest account state, computing windowed features. Alerts stream to Kafka; enriched events land in Iceberg for history. CDC provides fresh, ordered, delete-aware inputs.
**Stack:** Debezium · Kafka · Apache Flink · Apache Iceberg · PostgreSQL

### 4. Millisecond cache invalidation
**Problem:** A product page served from Redis shows stale prices for up to 5 minutes after a Postgres update, due to TTL caching.
**Solution:** Deploy the Debezium Postgres connector (`wal_level=logical`) on the products table. A lightweight Kafka Streams consumer evicts/refreshes `product:{id}` in Redis on any u/d change event — cache reflects the DB within milliseconds; deletes handled via `op='d'`.
**Stack:** Debezium · PostgreSQL · Kafka · Redis · Kafka Streams

---

## Cheat Sheet

**Concept**
- CDC = capture inserts/updates/deletes from the DB log, stream as ordered events.
- Replaces batch imports (Sqoop): lower latency, lower load, captures deletes.

**Approaches:** log-based (best) · query-based (misses deletes) · trigger-based (double writes).

**Envelope:** `op` (c/u/d/r/t) · `before` · `after` · `source` (db/table/LSN/txId/ts_ms) · `ts_ms`. Key = PK.

**Connectors**
- MySQL → binlog (`binlog_format=ROW`, `log_bin`, `REPLICATION SLAVE/CLIENT`).
- Postgres → logical decoding of WAL (`pgoutput`, `wal_level=logical`, replication slot).
- MongoDB → oplog / change streams (replica set).
- Oracle → LogMiner (supplemental logging).

**Phases:** snapshot (`op:'r'`) → streaming. Incremental snapshot = concurrent, resumable backfill.

**Deletes:** `op:'d'` + tombstone (key, null value) → compaction removes the key.

**Key SMTs**
- `ExtractNewRecordState` (unwrap) → flat row for sinks.
- `EventRouter` → outbox → business topics.

**Outbox pattern:** write business row + outbox row in one txn → Debezium publishes → solves the dual-write problem.

**Delivery:** at-least-once by default → make consumers idempotent (upsert by PK, keep highest LSN). Connect EOS available for capable connectors.

**Sinking:** `MERGE INTO target USING changes ON pk` — `DELETE` on `op='d'`, else upsert; order by LSN per key. Delta DLT `apply_changes` / Snowflake Stream+Task.

**Gotchas:** Postgres slots retain WAL (monitor + heartbeat) · ordering is per-partition not global · use txn-metadata topic for cross-table order · register Avro schemas & evolve BACKWARD-compatibly.

**Use cases:** replication/migration · cache invalidation · event-driven microservices · real-time analytics.
