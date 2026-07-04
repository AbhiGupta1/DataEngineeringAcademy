/* Applied Playbook — expert cross-stack content. Exposes window.RESOURCES_HTML */
window.RESOURCES_HTML = `
<div class="card">
  <h3>🗺️ How the eight engines fit together</h3>
  <div class="body">
    Think in <b>layers</b>, not tools. Each engine owns one job in the pipeline; mastery is knowing
    where each belongs and where it hands off.
    <pre><span class="lang">architecture</span><button class="copy">Copy</button><code>  SOURCES            INGEST            STORE            PROCESS           SERVE / ORCHESTRATE
  ┌─────────┐      ┌─────────┐      ┌─────────┐      ┌──────────┐      ┌──────────────────┐
  │ RDBMS   │──────▶ Sqoop   │──────▶         │      │ MapReduce│      │ Hive  (SQL/BI)   │
  │ (MySQL) │      │ (batch) │      │  HDFS   │──────▶ (legacy) │──────▶ HBase (random R/W)│
  ├─────────┤      ├─────────┤      │ (blocks │      ├──────────┤      ├──────────────────┤
  │ Apps /  │──────▶ Kafka   │──────▶  + repl)│──────▶  Spark   │──────▶ Data marts / ML   │
  │ logs    │      │(stream) │      │  YARN   │      │(compute) │      └──────────────────┘
  └─────────┘      └─────────┘      └─────────┘      └──────────┘               ▲
                                                                                 │
                        ┌───────────────  Airflow orchestrates the whole DAG ────┘
                        └──  schedules Sqoop → Spark → Hive → quality checks → alerts</code></pre>
    <ul>
      <li><b>Storage layer:</b> HDFS (blocks, replication, YARN scheduling).</li>
      <li><b>Ingestion:</b> Sqoop for bulk RDBMS→lake batch loads; Kafka for real-time event streams.</li>
      <li><b>Compute:</b> MapReduce (the original paradigm), superseded by Spark (in-memory DAG engine).</li>
      <li><b>Access:</b> Hive for SQL analytics over files; HBase for low-latency random key lookups.</li>
      <li><b>Orchestration:</b> Airflow wires it all into scheduled, retriable, observable DAGs.</li>
    </ul>
  </div>
</div>

<div class="card">
  <h3>🏗️ Reference pipeline 1 — Nightly batch lakehouse</h3>
  <div class="body">Classic "modernize the warehouse" pattern. Pull operational tables, transform, publish curated SQL tables, all scheduled.</div>
  <pre><span class="lang">pipeline</span><button class="copy">Copy</button><code>Airflow DAG (daily @ 02:00)
 ├─ 1. Sqoop incremental import   orders (--incremental lastmodified --check-column updated_at)
 │       MySQL ──▶ /raw/orders/dt=YYYY-MM-DD   (Parquet, snappy)
 ├─ 2. Spark transform            dedupe, SCD-2 merge, enrich, data-quality asserts
 │       /raw ──▶ /curated/fact_orders  (partitioned by order_date)
 ├─ 3. Hive DDL                   MSCK REPAIR TABLE / ALTER TABLE ADD PARTITION
 ├─ 4. DQ gate                    row-count + null-rate checks; fail DAG if breached
 └─ 5. Notify                     Slack/email on success or SLA miss</code></pre>
  <div class="stack"><span>Sqoop</span><span>Spark</span><span>Hive</span><span>HDFS</span><span>Airflow</span></div>
</div>

<div class="card">
  <h3>⚡ Reference pipeline 2 — Real-time streaming (Kappa)</h3>
  <div class="body">Event-driven. One streaming code path serves both real-time dashboards and the historical store — no separate batch layer.</div>
  <pre><span class="lang">pipeline</span><button class="copy">Copy</button><code>Producers ──▶ Kafka topic (partitioned by user_id, retention 7d)
                 │
                 ▼
Spark Structured Streaming   readStream.format("kafka")
   ├─ parse + validate (quarantine bad records to a dead-letter topic)
   ├─ windowed aggregations (5-min tumbling, watermark for late data)
   ├─ upsert hot state ──▶ HBase   (row key = reverse-ts + user_id, for fast lookups)
   └─ append raw+curated ──▶ HDFS/Delta   (exactly-once via checkpoint + idempotent sink)
Serving: HBase for point reads, Hive/Spark SQL for analytics over the lake.</code></pre>
  <div class="stack"><span>Kafka</span><span>Spark Streaming</span><span>HBase</span><span>HDFS</span></div>
</div>

<div class="card">
  <h3>🧭 Which tool when — decision matrix</h3>
  <div class="body">
    <ul>
      <li><b>Bulk-move a whole SQL table into the lake?</b> → Sqoop (or Spark JDBC in modern stacks).</li>
      <li><b>Continuous events, sub-second, replayable?</b> → Kafka.</li>
      <li><b>Ad-hoc SQL / BI over huge files?</b> → Hive (or Spark SQL).</li>
      <li><b>Millisecond random read/write by key, high write volume?</b> → HBase.</li>
      <li><b>Complex multi-stage transforms, ML, iterative jobs?</b> → Spark (never raw MapReduce for new work).</li>
      <li><b>Schedule, retry, backfill, and monitor pipelines?</b> → Airflow.</li>
      <li><b>Understand the paradigm behind it all?</b> → MapReduce (learn it, don't build on it).</li>
    </ul>
  </div>
</div>

<div class="card">
  <h3>🚀 Performance patterns that transfer across the stack</h3>
  <div class="body">
    <ul>
      <li><b>Partition by what you filter on</b> (Hive partitions, Kafka partition keys, Spark <code>partitionBy</code>, HBase row-key prefix). Enables pruning / parallelism.</li>
      <li><b>Beat the small-files problem</b> — compact to ~128&nbsp;MB+ files; it cripples HDFS NameNode memory, Hive planning and Spark task counts alike.</li>
      <li><b>Columnar + compression</b> (Parquet/ORC + snappy/zstd) everywhere you store analytical data.</li>
      <li><b>Broadcast the small side</b> of a join in Spark; use map-side / bucket-map joins in Hive.</li>
      <li><b>Avoid data skew</b> — salt hot keys (Spark joins, HBase row keys, Kafka partitioning).</li>
      <li><b>Push work down</b> — predicate/column pushdown to the file format; filter before shuffle.</li>
      <li><b>Idempotency</b> — every task (Airflow, Sqoop, Spark sink) must be safe to re-run after failure.</li>
    </ul>
  </div>
</div>

<div class="card">
  <h3>❌ Anti-patterns to call out in interviews</h3>
  <div class="body">
    <ul>
      <li><code>collect()</code> on a large Spark DataFrame → driver OOM. Use <code>write</code>/<code>take</code>/<code>show</code>.</li>
      <li>Millions of tiny files in HDFS → NameNode heap exhaustion.</li>
      <li>Sequential (monotonic) HBase row keys → region hotspotting; one server does all writes.</li>
      <li>Too many Sqoop mappers on a table with no split column → duplicate/uneven splits.</li>
      <li>Airflow tasks that carry big data through XCom → use a shared store (HDFS/S3), pass pointers.</li>
      <li>Wide Spark transformations without caching a reused DataFrame → recomputation of the whole lineage.</li>
      <li>Relying on Kafka for long-term storage of truth → it's a buffer; land data in the lake.</li>
    </ul>
  </div>
</div>

<div class="card">
  <h3>☁️ On-prem → cloud / modern equivalents</h3>
  <div class="body">Interviewers love "how would you do this today?". Map each engine to its managed cousin:
    <ul>
      <li><b>HDFS</b> → S3 / ADLS / GCS object storage.</li>
      <li><b>MapReduce</b> → Spark, or serverless (Glue, Dataproc, EMR, Databricks).</li>
      <li><b>Hive</b> → Spark SQL, Trino/Presto, BigQuery, Snowflake, Athena; <b>Hive Metastore</b> → Glue Catalog / Unity Catalog.</li>
      <li><b>HBase</b> → Bigtable, DynamoDB, Cassandra.</li>
      <li><b>Sqoop (retired)</b> → Spark JDBC, Fivetran, AWS DMS, Airbyte, NiFi.</li>
      <li><b>Kafka</b> → Confluent Cloud, MSK, Kinesis, Pub/Sub.</li>
      <li><b>Airflow</b> → MWAA, Cloud Composer, Astronomer, Dagster/Prefect.</li>
      <li><b>Formats</b> → open table formats: Delta Lake, Apache Iceberg, Hudi (ACID on the lake).</li>
    </ul>
  </div>
</div>

<div class="card">
  <h3>🎓 Suggested study path</h3>
  <div class="body">
    <ol style="margin-left:18px">
      <li><b>Hadoop</b> — storage & scheduling foundation (HDFS + YARN).</li>
      <li><b>MapReduce</b> — the paradigm; understand why shuffle/sort exists.</li>
      <li><b>Hive</b> — SQL abstraction over files; partitioning & file formats.</li>
      <li><b>Sqoop</b> — get data in from RDBMS.</li>
      <li><b>HBase</b> — the NoSQL random-access counterpart.</li>
      <li><b>Kafka</b> — move from batch to streaming thinking.</li>
      <li><b>Spark</b> — the unifying compute engine (batch + stream + ML).</li>
      <li><b>Airflow</b> — orchestrate everything above into production DAGs.</li>
    </ol>
    Work each topic's <b>Learn → Flashcards → Quiz → Q&A → Scenarios</b>, then come back here and
    trace a full pipeline end to end from memory.
  </div>
</div>

<div class="card">
  <h3>✅ Interview / on-the-job readiness checklist</h3>
  <div class="body">
    <ul>
      <li>Draw the HDFS write path and explain replication + rack awareness.</li>
      <li>Explain narrow vs wide transformations and what triggers a shuffle in Spark.</li>
      <li>Design an HBase row key for a given access pattern without hotspotting.</li>
      <li>Choose a Kafka delivery semantic and justify it (at-least vs exactly-once).</li>
      <li>Partition + bucket a Hive table and explain partition pruning.</li>
      <li>Write an idempotent, retriable Airflow DAG with an SLA and a data-quality gate.</li>
      <li>Diagnose data skew and give three mitigations.</li>
      <li>Right-size mappers/executors/partitions for a given data volume.</li>
    </ul>
  </div>
</div>
`;
