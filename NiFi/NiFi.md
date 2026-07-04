# Apache NiFi — Complete Study Guide

## Overview

**Apache NiFi** is a **flow-based programming** system for **dataflow automation** — moving, routing, transforming, and mediating data between systems in real time. You build directed graphs of **processors** connected by **queues** on a live web canvas, and data flows through them as **FlowFiles**. It was born as NSA's "Niagarafiles," open-sourced in 2014, and now sits under Apache.

**The problem it solves.** Real integration is messy: sources push at different rates, formats disagree, networks fail, and you need to know exactly what happened to every byte for compliance. NiFi is purpose-built for this "logistics of data movement" — guaranteed delivery, buffering with **backpressure**, prioritized queuing, and full **data provenance/lineage** out of the box, all configurable at runtime with no code deploy.

**Where it sits in a modern platform.** NiFi is the **ingestion and routing layer** — the connective tissue between edge/IoT devices, on-prem databases, SaaS APIs, and your analytics core (Kafka, S3/ADLS/GCS, HDFS, Snowflake, Elasticsearch). A common pattern: **MiNiFi** on the edge → **NiFi** cluster does enrichment/routing → **Kafka** for the streaming backbone → **Spark/Flink** for heavy compute → warehouse. NiFi handles the "move and shape," not the "compute at scale."

**When to use it.** Heterogeneous sources/sinks; protocol mediation (HTTP, SFTP, JMS, MQTT, Kafka, syslog); content-based routing; format conversion (CSV↔JSON↔Avro↔Parquet); low-code ingestion your team can change without a release; strict lineage/audit needs; edge collection.

**When to avoid it.** Heavy per-record analytics, joins, aggregations, ML — that belongs in Spark/Flink. As a durable pub/sub log or message bus — that's Kafka. As a batch **job scheduler / orchestrator** with complex DAG dependencies, retries, and backfills — that's Airflow. NiFi is continuous *dataflow*, not workflow scheduling.

---

## Core Concepts

### FlowFile — the unit of data
A **FlowFile** is one piece of data moving through the flow. It has two parts:
- **Content** — the actual bytes (a file, a record, a message payload). Stored by reference in the **Content Repository**, so NiFi passes pointers, not copies.
- **Attributes** — key/value metadata (a map): `filename`, `uuid`, `path`, `mime.type`, plus anything you add. Attributes drive routing and are manipulated with the **Expression Language**.

FlowFiles are **immutable in spirit**: processors emit new versions, and the old content is retained (copy-on-write) so provenance can replay it.

### Processor — the unit of work
A **processor** does one thing: fetch, transform, route, or send. NiFi ships 300+. Each has **properties** (config), **relationships** (named outcomes like `success`/`failure`/`matched`), scheduling, and concurrency settings.

| Category | Processors |
|---|---|
| **Ingest** | `GetFile`, `ListFile`+`FetchFile`, `ConsumeKafka`, `GetSFTP`, `ListenHTTP`, `ConsumeJMS`, `GetMongo`, `QueryDatabaseTable` |
| **Egress** | `PutFile`, `PublishKafka`, `PutS3Object`, `PutDatabaseRecord`, `PutHDFS`, `PutElasticsearchRecord` |
| **Route** | `RouteOnAttribute`, `RouteOnContent`, `RouteText` |
| **Transform** | `JoltTransformJSON`, `UpdateAttribute`, `ReplaceText`, `ConvertRecord`, `QueryRecord`, `SplitJson`, `MergeContent` |
| **Call out** | `InvokeHTTP`, `ExecuteScript`, `ExecuteStreamCommand` |

### Connection & Queue
A **connection** links one processor's relationship to the next processor. It holds a **queue** — a durable buffer of FlowFiles. Queues have **backpressure thresholds** and a **prioritizer**.

### Backpressure & Prioritization
- **Backpressure** — a connection stops the *upstream* processor from producing once its queue hits a limit: **Object Threshold** (default 10,000 FlowFiles) or **Size Threshold** (default 1 GB). This propagates backward, protecting the whole flow from overload.
- **Prioritizers** decide queue order: `FirstInFirstOut`, `NewestFlowFileFirst`, `OldestFlowFileFirst`, `PriorityAttribute` (order by a `priority` attribute).
- **Back Pressure Expiration** ages off FlowFiles older than a TTL (e.g., `1 hour`) to shed stale data.

### Data Provenance / Lineage
NiFi records a **provenance event** for every action on every FlowFile (RECEIVE, CLONE, FORK, ROUTE, CONTENT_MODIFIED, ATTRIBUTES_MODIFIED, SEND, DROP). You can **view the full lineage graph** of any FlowFile, see exactly which processors touched it and when, inspect content **before and after** each step, and **replay** a FlowFile from any point. This is NiFi's killer differentiator for audit/compliance.

### Record-oriented processing
Instead of one FlowFile per record, treat a FlowFile as a **batch of records** with a schema. **Record Readers** (CSV, JSON, Avro, Parquet, Grok) parse; **Record Writers** serialize back out. Processors like `QueryRecord`, `ConvertRecord`, `PartitionRecord`, `PutDatabaseRecord`, and `PublishKafkaRecord` operate on the whole batch — hugely more efficient than splitting. Schemas live in an **AvroSchemaRegistry** or Confluent Schema Registry.

### NiFi vs Kafka vs Airflow

| | **NiFi** | **Kafka** | **Airflow** |
|---|---|---|---|
| Core job | Route & transform dataflow | Durable event log / pub-sub | Schedule & orchestrate workflows |
| Model | Live processor graph, per-FlowFile | Append-only partitioned topics | DAG of tasks on a schedule/trigger |
| State of data | Transient (in-flight, buffered) | Persisted for a retention window | Metadata only; tasks move the data |
| Delivery | Guaranteed, backpressure, replay | At-least/exactly-once, replay via offset | Depends on the task's operator |
| Best at | Heterogeneous ingest, mediation, lineage | High-throughput streaming backbone | Batch pipelines, dependencies, backfills |
| Weak at | Heavy compute, long-term storage | Transformation, routing logic | Continuous per-message streaming |

They are **complementary**, not competitors: MiNiFi/NiFi ingest → Kafka streams → Airflow schedules the downstream Spark/dbt jobs.

---

## Architecture

```
                         ┌───────────────────────────────────────────────┐
                         │                 NiFi JVM Node                  │
                         │                                                │
   Web UI (canvas) ──────┤   ┌──────────────────────────────────────┐    │
                         │   │          FLOW CONTROLLER              │    │
                         │   │  schedules processors, hands out      │    │
                         │   │  threads from the timer/event pools   │    │
                         │   └───────┬───────────────┬──────────────┘    │
                         │           │ runs           │ reads/writes      │
                         │     ┌─────▼─────┐    ┌──────▼──────────────┐   │
                         │     │ Processors│    │   3 Repositories    │   │
                         │     │  + Queues │    │ ┌─────────────────┐ │   │
                         │     └───────────┘    │ │ FlowFile Repo   │ │   │  attrs + queue state (WAL)
                         │                      │ ├─────────────────┤ │   │
                         │                      │ │ Content Repo    │ │   │  actual bytes (copy-on-write)
                         │                      │ ├─────────────────┤ │   │
                         │                      │ │ Provenance Repo │ │   │  lineage events (indexed)
                         │                      │ └─────────────────┘ │   │
                         │                      └─────────────────────┘   │
                         └──────────────┬────────────────────────────────┘
                                        │ cluster coordination + leader election
                                  ┌─────▼──────┐
                                  │ ZooKeeper  │   Cluster Coordinator + Primary Node election
                                  └────────────┘
```

**Components:**
- **Flow Controller** — the engine/scheduler. Maintains the flow, allocates threads from the **Timer Driven** and **Event Driven** thread pools, and triggers processors when work is available.
- **FlowFile Repository** — a **write-ahead log** of every FlowFile's current attributes and which queue it sits in. This is what makes delivery **guaranteed** across restarts.
- **Content Repository** — stores FlowFile **content** bytes. Copy-on-write and reference-counted, so many FlowFiles can share content and provenance can access historical versions.
- **Provenance Repository** — an indexed, searchable store of provenance events enabling lineage and replay.
- **Process Group** — a named, nestable container of processors (a subflow). Enables modularity, and has **Input/Output Ports** as its boundary. The **root** canvas is itself a process group.
- **Templates** *(legacy)* — reusable XML snapshots of a flow fragment. Largely superseded by **NiFi Registry** version control.
- **Controller Services** — shared, flow-wide resources: `DBCPConnectionPool` (JDBC), `AvroSchemaRegistry`, `StandardSSLContextService`, `AWSCredentialsProviderControllerService`, record readers/writers.
- **Reporting Tasks** — background jobs that push metrics/provenance out (e.g., `SiteToSiteProvenanceReportingTask`, Prometheus).

**Clustering.** NiFi uses a **zero-master, every-node-runs-the-same-flow** model. **ZooKeeper** elects a **Cluster Coordinator** (manages node membership/heartbeats) and a **Primary Node** (the only node that runs "isolated" source processors like `GetSFTP` to avoid duplicate pulls). Data is partitioned across nodes; **site-to-site** load-balances between them. NiFi 1.x needs external/embedded ZooKeeper; NiFi 2.x can also run on ZooKeeper but simplifies clustering.

**Site-to-Site (S2S).** NiFi's native, secure, high-efficiency protocol to move FlowFiles between NiFi (or MiNiFi) instances. It's peer-aware (auto load-balances across cluster nodes), compressed, and backpressure-aware — the standard way to connect edge → central and cluster → cluster.

---

## Hands-on / Code

**FlowFile attribute update with Expression Language** (`UpdateAttribute` property values):
```text
# derive a partition path from the ingest time
dest.dir       = /data/${now():format('yyyy/MM/dd')}/${kafka.topic}
# uppercase a header, default when missing
tenant         = ${http.headers.x-tenant:toUpper():isEmpty():ifElse('UNKNOWN', ${http.headers.x-tenant:toUpper()})}
# numeric guard
is.large       = ${fileSize:gt(1048576)}
# build a routing key
route.key      = ${filename:substringBefore('.'):replaceAll('[^a-zA-Z0-9]','_')}
```

**RouteOnAttribute** — each property becomes a named relationship whose boolean EL decides membership:
```text
priority     ${priority:equals('high'):or(${amount:toNumber():gt(10000)})}
eu_region    ${region:startsWith('eu-')}
malformed    ${mime.type:isEmpty():or(${filename:endsWith('.tmp')})}
```

**QueryRecord** — run SQL over the records inside a FlowFile; each property is a dynamic relationship:
```sql
-- relationship: high_value  (JSON in, JSON out via configured reader/writer)
SELECT customer_id, order_total, order_ts
FROM   FLOWFILE
WHERE  order_total > 1000 AND status = 'PAID'
```

**JoltTransformJSON** — declarative JSON-to-JSON restructuring (spec property):
```json
[
  {
    "operation": "shift",
    "spec": {
      "id":        "orderId",
      "cust":      { "name": "customer.fullName", "id": "customer.id" },
      "items":     { "*": { "sku": "lines[&1].sku", "qty": "lines[&1].quantity" } }
    }
  },
  { "operation": "default", "spec": { "source": "nifi", "version": 2 } }
]
```

**Kafka → transform → S3, record-oriented** (conceptual flow):
```text
ConsumeKafkaRecord_2_6  (JsonTreeReader → AvroRecordSetWriter, schema from AvroSchemaRegistry)
   └─success──▶ QueryRecord   SELECT * FROM FLOWFILE WHERE eventType='purchase'
        └─purchases──▶ MergeContent  (bin: 128 MB or 5 min, whichever first)
              └─merged──▶ PutS3Object  Bucket=lake-raw  Key=purchases/${now():format('yyyy/MM/dd/HH')}/${uuid}.avro
```

**InvokeHTTP** — call an API and route on the returned status code:
```text
HTTP Method            POST
Remote URL             https://api.example.com/v1/enrich
Request Content-Type   application/json
# relationships auto-created: Original, Response, Retry, No Retry, Failure
# response status lands in attribute:  ${invokehttp.status.code}
```

**MiNiFi C2 / edge config** (MiNiFi C++ `config.yml` excerpt — tail a log, send via S2S):
```yaml
Flow Controller:
  name: edge-log-collector
Processors:
  - name: TailAppLog
    class: org.apache.nifi.processors.standard.TailFile
    scheduling period: 10 sec
    Properties:
      File to Tail: /var/log/app/app.log
Remote Process Groups:
  - name: to-central-nifi
    url: https://nifi.central:8443/nifi
    transport protocol: HTTP
    Input Ports:
      - id: 1a2b3c4d-....
        name: from-edge
```

**Deploy a versioned flow via NiFi Registry (Toolkit CLI):**
```bash
# register the running registry with NiFi, then version a process group from the UI.
# CLI: import a versioned flow into a target NiFi and start it
nifi-toolkit/bin/cli.sh nifi pg-import \
  --bucketIdentifier 7f9c... --flowIdentifier a1b2... --flowVersion 3 \
  --baseUrl https://nifi.prod:8443

# promote: export flow JSON from dev registry, import to prod registry
cli.sh registry export-flow-version -b <bucket> -f <flow> -fv 3 -o flow.json
cli.sh registry import-flow-version -b <bucket> -f <flow> -i flow.json
```

**Backpressure / prioritizer config on a connection** (set in the UI, shown here as intent):
```text
Back Pressure Object Threshold : 10000
Back Pressure Data Size        : 1 GB
FlowFile Expiration            : 30 min
Prioritizers                   : PriorityAttribute, OldestFlowFileFirst
Load Balance Strategy          : Round robin   (across cluster nodes)
```

---

## Q&A

### Basic

**Q: What is Apache NiFi in one sentence?**
A: A **flow-based, low-code dataflow tool** for automating the movement, routing, and transformation of data between systems, with guaranteed delivery and full data provenance, all configured live on a web canvas.

**Q: What is a FlowFile?**
A: The unit of data in NiFi. It has **content** (the bytes, held by reference in the Content Repository) and **attributes** (a key/value metadata map like `filename`, `uuid`, `mime.type`). Processors act on FlowFiles and attributes drive routing.

**Q: What is a processor?**
A: A component that performs one dataflow task — ingest, route, transform, or send. It has configurable **properties**, named **relationships** (outcomes such as `success`/`failure`), and scheduling. Examples: `GetFile`, `ConsumeKafka`, `InvokeHTTP`, `PutS3Object`, `QueryRecord`.

**Q: What is a connection and a queue?**
A: A **connection** joins a processor's relationship to the next processor and carries a **queue** — a durable, persisted buffer of FlowFiles waiting to be processed. Queues have backpressure limits and a prioritizer.

**Q: What are a processor's relationships?**
A: Named outcomes of processing a FlowFile — most commonly `success` and `failure`, but also processor-specific ones like `matched`/`unmatched`, `Response`/`Retry`. You wire each relationship to a downstream connection (or auto-terminate it).

**Q: What is backpressure?**
A: A connection's mechanism to stop the **upstream** processor from producing once the queue exceeds an **object count** (default 10,000) or **size** (default 1 GB) threshold. It propagates backward to protect the whole flow from overload.

**Q: What is data provenance in NiFi?**
A: An automatic, per-FlowFile audit trail. NiFi records every event (RECEIVE, ROUTE, FORK, CONTENT_MODIFIED, SEND, DROP), lets you view a FlowFile's full **lineage graph**, inspect content before/after each step, and **replay** it from any point.

**Q: What is a Process Group?**
A: A named, nestable container for a subflow — used to modularize and reuse logic. Its boundary is defined by **Input Ports** and **Output Ports**. The root canvas is itself the top-level process group.

### Intermediate

**Q: What is the NiFi Expression Language?**
A: A small language for evaluating and manipulating **FlowFile attributes** (and system/env properties) inside processor properties. Syntax is `${attribute:function(args)}`, chainable: `${filename:toUpper():substringBefore('.')}`. Used heavily in `UpdateAttribute`, `RouteOnAttribute`, and dynamic property values.

**Q: Explain the three repositories.**
A: **FlowFile Repository** — a write-ahead log of every FlowFile's attributes and queue location (guarantees delivery across restarts). **Content Repository** — the actual content bytes, copy-on-write and reference-counted. **Provenance Repository** — an indexed store of lineage events enabling search and replay. Separating them lets NiFi pass lightweight references while retaining history.

**Q: What is record-oriented processing and why use it?**
A: Treat a FlowFile as a **batch of records** with a schema rather than one record per FlowFile. **Record Readers** (CSV/JSON/Avro/Parquet) parse and **Record Writers** serialize; processors like `QueryRecord`, `ConvertRecord`, `PartitionRecord`, `PutDatabaseRecord` operate on the whole batch. It's far more efficient (fewer FlowFiles, less overhead) than `SplitJson`-style per-record flows.

**Q: What are Controller Services?**
A: Shared, flow-wide resources referenced by many processors — e.g., `DBCPConnectionPool` (JDBC pool), `AvroSchemaRegistry`, `StandardSSLContextService`, AWS credentials providers, and record readers/writers. Configure once, reuse everywhere.

**Q: What is Site-to-Site (S2S)?**
A: NiFi's native, secure, efficient protocol to transfer FlowFiles between NiFi/MiNiFi instances. It's peer-aware (auto load-balances across cluster nodes), compressed, and backpressure-aware — the standard edge→central and cluster→cluster transport.

**Q: How do prioritizers work?**
A: Each connection can attach prioritizers that order its queue: `FirstInFirstOut`, `NewestFlowFileFirst`, `OldestFlowFileFirst`, or `PriorityAttribute` (sorts by a `priority` attribute). First matching prioritizer wins; useful for expediting high-value data.

**Q: What is the difference between GetFile and ListFile+FetchFile?**
A: `GetFile` pulls and **deletes** files from one directory on the local node — not cluster-safe for shared storage. `ListFile` (run on the **Primary Node**) emits a FlowFile per file *listing* with attributes, which fans out across the cluster to `FetchFile` that actually reads content — cluster-safe and load-balanced.

**Q: What is NiFi Registry?**
A: A companion app for **version control of flows**. You place a Process Group under version control; commits are stored in **buckets** with a full version history, enabling rollback, diffing, and promotion of the same flow from dev→test→prod.

**Q: What is MiNiFi?**
A: A lightweight NiFi agent for the **edge/IoT** — a small-footprint Java or C++ subset that runs on constrained devices to collect data at the source and forward it (usually via **Site-to-Site**) to a central NiFi. Designed for headless, remotely-managed (C2) operation.

### Advanced

**Q: How does NiFi guarantee delivery across a crash?**
A: The **FlowFile Repository** is a write-ahead log: before a FlowFile transfers between queues, its new state is persisted. On restart, NiFi replays the WAL and restores every FlowFile to its last known queue. Content lives in the **Content Repository** (copy-on-write), so both attributes and bytes survive. Nothing is acknowledged to a source until it's durably in the flow.

**Q: How does clustering work and what is the Primary Node?**
A: Every node runs an identical copy of the flow and processes its own share of the data (**zero-master**). **ZooKeeper** elects a **Cluster Coordinator** (membership/heartbeats) and a **Primary Node**. Source processors marked "**On Primary Node**" run only there — this prevents duplicate pulls from a single source like SFTP; the fetched data is then load-balanced across the cluster.

**Q: How do you avoid duplicate ingestion in a cluster?**
A: Use the **ListX + FetchX** pattern with **List** scheduled **On Primary Node** (single lister), then load-balance the listing connection so **Fetch** runs cluster-wide. Alternatively, use processors that track state via NiFi's distributed **State Management** (ZooKeeper-backed) so only one node claims each item.

**Q: How do you tune throughput?**
A: Increase **Concurrent Tasks** on hot processors; use **record-oriented** processors to cut FlowFile count; `MergeContent`/`MergeRecord` to batch small files before egress; raise **backpressure thresholds** where memory allows; grow the **Timer Driven Thread Pool**; put the three repositories on **separate fast disks**; and prefer `PutDatabaseRecord`/`PublishKafkaRecord` over per-record processors.

**Q: How does content-repository copy-on-write and reference counting work?**
A: Content is stored in append-only **resource claims** shared by many FlowFiles. A processor that "modifies" content writes a **new** claim and updates the FlowFile's pointer; the old claim persists as long as any FlowFile (or provenance event) references it. A reference count drives eventual cleanup, which is why provenance can replay historical content.

**Q: How do you promote a flow from dev to prod safely?**
A: Version the Process Group in **NiFi Registry**. Use **parameter contexts** (not hard-coded values) for environment-specific config (URLs, credentials via sensitive parameters). Export the flow version and import it into the prod Registry, then deploy via the Toolkit **CLI** (`pg-import`) — the flow logic stays identical while parameters differ per environment.

**Q: What are Parameter Contexts and why prefer them over Expression Language variables?**
A: **Parameter Contexts** are named sets of `#{param}` values (including **sensitive** ones) bound to process groups. Unlike the older variable registry, they support sensitive values, are versioned with the flow in Registry, and cleanly separate config from logic — the modern way to parameterize a NiFi flow.

**Q: When would you choose NiFi over Kafka Connect for ingestion?**
A: When you need **complex, content-based routing and mediation** across many heterogeneous protocols with **visual, runtime-editable** flows and **built-in lineage**. Kafka Connect is leaner and better when the job is purely "move data in/out of Kafka with a known connector." NiFi shines at the messy any-to-any middle; the two often coexist.

### Scenario-based

**Q: A downstream S3 bucket becomes unavailable for an hour. What happens to the flow, and how do you make it graceful?**
A: FlowFiles accumulate in the `PutS3Object` input queue until it hits **backpressure**, which pauses the upstream producers — nothing is lost because everything is persisted in the FlowFile/Content repos. Route the `failure` relationship back into `PutS3Object` (a **retry loop**) with `RetryFlowFile` (or penalty/yield) so transient errors self-heal. Set a sensible **FlowFile Expiration** to shed truly stale data, and size the queue so an hour of buffering fits your disk.

**Q: You must ingest from 500 edge devices with intermittent connectivity and prove chain-of-custody. Design it.**
A: Run **MiNiFi** on each device tailing/collecting locally, buffering when offline. Ship to a central **NiFi cluster** over **Site-to-Site** (secure, backpressure-aware, auto load-balanced across nodes). In NiFi, enrich/validate, then fan out to Kafka/S3. **Data provenance** on every FlowFile gives the auditable chain-of-custody; version the flow in **Registry** for reproducibility.

**Q: A JSON API returns nested records; you need only paid orders, flattened, landed as hourly Parquet in the lake. Build the flow.**
A: `InvokeHTTP` (or `ConsumeKafkaRecord`) → `JoltTransformJSON` to flatten → `QueryRecord` with `SELECT ... WHERE status='PAID'` (JSON reader, **Parquet writer**) → `MergeRecord` binning by 128 MB / 5 min → `PutS3Object` keyed `orders/${now():format('yyyy/MM/dd/HH')}/${uuid}.parquet`. All record-oriented, so it stays efficient at volume.

**Q: One tenant's traffic is starving others in a shared flow. How do you prioritize?**
A: Tag each FlowFile with a `priority` attribute in `UpdateAttribute` (e.g., high-value tenants → `1`), then attach the **`PriorityAttribute`** prioritizer to the shared connections so their FlowFiles jump the queue. For hard isolation, `RouteOnAttribute` to split tenants into separate connections/process groups with independent concurrency and backpressure.

**Q: How do you connect NiFi to an Airflow-orchestrated batch pipeline?**
A: NiFi handles **continuous ingestion** landing files in S3/HDFS and emits a signal — e.g., `PutS3Object` triggers an S3 event, or NiFi calls Airflow's REST API via `InvokeHTTP` to trigger a DAG once a partition is complete (a "landing marker" file). Airflow then schedules the **Spark/dbt** compute. NiFi = move & shape; Airflow = schedule & depend.

---

## Real-World Scenarios

### 1) Edge IoT telemetry → central lake with lineage
**Problem.** A fleet of factory sensors emits telemetry over MQTT; connectivity is flaky and compliance requires proof of what data arrived when.
**Solution.** **MiNiFi C++** agents on gateways consume MQTT locally and buffer during outages. They forward via **Site-to-Site** to a 3-node **NiFi cluster** (ZooKeeper-coordinated). NiFi validates schema with a **Record Reader** + `AvroSchemaRegistry`, drops malformed records via `RouteOnAttribute`, enriches with device metadata (`LookupRecord` against a DB), then `MergeRecord` into 5-minute Parquet bins to `PutS3Object`. Every FlowFile's **provenance** provides chain-of-custody; the flow is versioned in **NiFi Registry**.
**Stack:** MiNiFi, NiFi, ZooKeeper, S3, Avro/Parquet.

### 2) API → Kafka streaming backbone with content-based routing
**Problem.** A partner exposes an order webhook; orders must be validated, split by region for GDPR, and published to region-specific Kafka topics feeding Flink jobs.
**Solution.** `ListenHTTP` receives webhooks → `ValidateRecord` against a schema (`invalid` → dead-letter to S3) → `QueryRecord`/`RouteOnAttribute` on `region` → `PublishKafkaRecord` to `orders-eu`, `orders-us`, etc. Backpressure protects the flow if Kafka slows; provenance tracks every payload. **Flink** downstream does the stateful streaming compute — NiFi stays out of heavy processing.
**Stack:** NiFi, Kafka, Flink, S3 (DLQ), Schema Registry.

### 3) CDC-style DB ingestion into Snowflake, orchestrated with Airflow
**Problem.** Incrementally pull new rows from an on-prem Postgres into Snowflake hourly, then run dbt transforms.
**Solution.** `QueryDatabaseTable` (stateful, tracks a `updated_at` max column) pulls deltas via a `DBCPConnectionPool` → `ConvertRecord` to Parquet → `PutS3Object` into a Snowflake external stage → NiFi writes a **landing marker** and calls **Airflow's REST API** with `InvokeHTTP` to trigger the DAG. Airflow runs `COPY INTO` + **dbt** models. NiFi owns extract-and-land; Airflow owns schedule-and-transform.
**Stack:** NiFi, Postgres, S3, Snowflake, Airflow, dbt.

### 4) Multi-format file consolidation for a data lake
**Problem.** Vendors drop CSV, TSV, and JSON files onto SFTP at random; the lake needs uniform, compacted Avro.
**Solution.** `ListSFTP` (**On Primary Node**) → load-balanced → `FetchSFTP` reads content cluster-wide → `ConvertRecord` (auto-detect reader by `mime.type`, Avro writer with a registry schema) → `MergeContent` compacts small files into ~256 MB blobs → `PutHDFS`/`PutS3Object`. Backpressure and prioritizers keep the SFTP source from overwhelming the cluster; provenance proves each vendor file was processed exactly once.
**Stack:** NiFi (cluster), SFTP, Avro, HDFS/S3.

---

## Cheat Sheet

**Building blocks:** FlowFile (content + attributes) · Processor (properties + relationships) · Connection/Queue · Process Group (Input/Output Ports) · Controller Service (shared) · Reporting Task.

**Repositories:** FlowFile (WAL of attrs+queue, guarantees delivery) · Content (bytes, copy-on-write) · Provenance (lineage/replay). Put each on a **separate fast disk**.

**Key processors:** Ingest `GetFile`/`ListFile`+`FetchFile`/`ConsumeKafka`/`ListenHTTP`/`QueryDatabaseTable` · Route `RouteOnAttribute`/`RouteOnContent` · Transform `UpdateAttribute`/`JoltTransformJSON`/`ConvertRecord`/`QueryRecord`/`MergeContent` · Call `InvokeHTTP` · Egress `PutS3Object`/`PublishKafka`/`PutDatabaseRecord`/`PutHDFS`.

**Backpressure defaults:** 10,000 objects OR 1 GB per connection → pauses upstream.
**Prioritizers:** FIFO · NewestFirst · OldestFirst · **PriorityAttribute**.

**Expression Language:** `${attr:func():func()}` — e.g. `${filename:toUpper():substringBefore('.')}`, `${now():format('yyyy/MM/dd')}`, `${size:gt(1048576)}`.

**Record path:** Reader (CSV/JSON/Avro/Parquet) → record processor (`QueryRecord`/`ConvertRecord`/`PartitionRecord`) → Writer. Schemas in `AvroSchemaRegistry`.

**Cluster:** zero-master, every node runs the same flow · **ZooKeeper** elects Cluster Coordinator + **Primary Node** · run single-source pulls **On Primary Node** · load-balance connections across nodes.

**Governance:** version flows in **NiFi Registry** (buckets/versions) · parameterize with **Parameter Contexts** (sensitive-aware) · promote dev→prod via Toolkit **CLI**.

**Edge:** **MiNiFi** (Java/C++) collects at source → **Site-to-Site** → central NiFi.

**Positioning:** NiFi = route/transform/mediate & lineage · Kafka = durable streaming log · Airflow = schedule/orchestrate DAGs. Use together, not instead.
