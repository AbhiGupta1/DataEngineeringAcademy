window.TOPICS = window.TOPICS || [];
window.TOPICS.push({
  id: "flink",
  name: "Apache Flink",
  icon: "🐿️",
  color: "#e6526f",
  tagline: "Stream-first, stateful, exactly-once processing with event-time correctness at millisecond latency.",
  sections: [
    {
      title: "Stream-first vs micro-batch",
      body: "Flink treats the <b>stream as the fundamental abstraction</b> and processes records <b>one at a time</b> as they arrive; batch is just a bounded stream. Spark Structured Streaming (by default) groups records into small <b>micro-batches</b> triggered on an interval, so latency is bounded by that interval. Flink's continuous operators give <b>millisecond latency</b>, native per-record <b>event-time</b> handling, and natural backpressure — the reference model for low-latency, correct streaming."
    },
    {
      title: "Notions of time",
      body: "<ul><li><b>Event time</b> — when the event actually happened (embedded in the record). Deterministic and reproducible across replays. Preferred for correctness.</li><li><b>Ingestion time</b> — when the event entered Flink (source-assigned).</li><li><b>Processing time</b> — wall-clock when an operator processes it. Lowest latency but non-deterministic and wrong under lateness or reprocessing.</li></ul>"
    },
    {
      title: "Watermarks & late data",
      body: "A <b>watermark</b> flows with the stream asserting \"event time has advanced to T — expect (almost) no events older than T.\" It tells Flink <b>when a window is complete</b> despite out-of-order arrival. A <code>bounded-out-of-orderness(5s)</code> strategy emits <code>watermark = maxEventTime - 5s</code>. <b>Late data</b> (below the watermark) is <b>dropped by default</b>; use <b>allowed lateness</b> to keep window state longer and refine results, and a <b>side output</b> to capture dropped-late events for a dead-letter path.",
      code: { lang: "java", src: "WatermarkStrategy\n  .<Event>forBoundedOutOfOrderness(Duration.ofSeconds(5))\n  .withTimestampAssigner((e, ts) -> e.eventTimeMillis)\n  .withIdleness(Duration.ofSeconds(30)); // don't let idle partitions stall watermarks" }
    },
    {
      title: "Windows",
      body: "<ul><li><b>Tumbling</b> — fixed, non-overlapping (per-minute counts).</li><li><b>Sliding / hopping</b> — fixed size + slide, overlapping (moving averages).</li><li><b>Session</b> — gap-based; closes after a period of inactivity (user sessions).</li><li><b>Global</b> — one window per key; needs a custom trigger.</li></ul>Windows are usually <b>keyed</b> (<code>keyBy</code> then <code>window</code>) so each key aggregates independently and in parallel.",
      code: { lang: "java", src: "events.keyBy(e -> e.userId)\n  .window(TumblingEventTimeWindows.of(Time.minutes(1)))\n  .allowedLateness(Time.seconds(30))\n  .aggregate(new CountAgg());" }
    },
    {
      title: "State: keyed vs operator",
      body: "<b>Keyed state</b> is scoped per key after <code>keyBy</code> — <code>ValueState</code>, <code>ListState</code>, <code>MapState</code>, <code>ReducingState</code>, <code>AggregatingState</code>. It's the workhorse for joins, dedup, aggregations, and sessionization, and is auto-repartitioned on rescale via <b>key groups</b>. <b>Operator state</b> is scoped per operator instance (e.g., Kafka source offsets), redistributed by even-split or union. <b>Broadcast state</b> pushes a rules/config stream to every instance."
    },
    {
      title: "State backends: HashMap vs RocksDB",
      body: "<b>HashMapStateBackend</b> keeps state as objects on the <b>JVM heap</b> — fastest access but bounded by heap and prone to GC pressure; good for small/medium state. <b>EmbeddedRocksDBStateBackend</b> stores state <b>off-heap on local disk</b>, scaling to GB–TB per task and supporting <b>incremental checkpoints</b>, at the cost of per-access serialization. Big stateful jobs use RocksDB. Checkpoint <i>storage</i> (S3/HDFS/GCS) is a separate concern from the backend."
    },
    {
      title: "Checkpointing (barriers)",
      body: "A <b>checkpoint</b> is an automatic, periodic, consistent snapshot of all operator state for exactly-once recovery. The JobManager injects <b>checkpoint barriers</b> into the sources; barriers flow with the data; when an operator has the barrier on <b>all</b> inputs (<b>barrier alignment</b>) it snapshots asynchronously and forwards the barrier. This is asynchronous barrier snapshotting (a Chandy–Lamport variant). <b>Unaligned checkpoints</b> let barriers overtake in-flight buffers to stay fast under backpressure.",
      code: { lang: "java", src: "env.enableCheckpointing(60_000);\nenv.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);\nenv.setStateBackend(new EmbeddedRocksDBStateBackend(true)); // incremental" }
    },
    {
      title: "Savepoints & upgrades",
      body: "A <b>savepoint</b> is a <b>manually triggered</b>, self-contained snapshot for operations: upgrade a job, change parallelism, migrate state, or A/B a new version. Savepoints are user-owned and never auto-deleted; checkpoints are engine-managed for failure recovery. Assign stable <b>operator UIDs</b> so state maps correctly across versions.",
      code: { lang: "bash", src: "flink stop --savepointPath s3://flink/savepoints <jobId>\nflink run --fromSavepoint s3://flink/savepoints/savepoint-abcd \\\n          --allowNonRestoredState my-job-v2.jar" }
    },
    {
      title: "Exactly-once & two-phase-commit sinks",
      body: "Checkpoints give exactly-once <b>state</b> internally. <b>End-to-end</b> exactly-once also needs the sink to use <b>two-phase commit</b>: on each checkpoint the sink <b>pre-commits</b> (writes to a staged/transactional area) and, only after the checkpoint completes across the whole job, <b>commits</b> (makes data visible atomically); on failure the pending txn is <b>aborted</b> on recovery. Kafka uses transactions (consumers read <code>read_committed</code>), files stage-then-rename, JDBC uses XA. Where 2PC isn't possible, use <b>idempotent upserts</b>."
    },
    {
      title: "CEP — complex event processing",
      body: "<b>FlinkCEP</b> matches <b>patterns</b> across event sequences: \"A then B within 10 min, but not C in between.\" Used for fraud (probe charge → large charge), security (3 failed logins then a success), and business alerts. Patterns support quantifiers (<code>times</code>, <code>oneOrMore</code>), conditions, <code>within</code> time constraints, and <code>notFollowedBy</code>.",
      code: { lang: "java", src: "Pattern.<LoginEvent>begin(\"fails\")\n  .where(SimpleCondition.of(e -> !e.success)).times(3).consecutive()\n  .next(\"success\").where(SimpleCondition.of(e -> e.success))\n  .within(Time.minutes(5));" }
    },
    {
      title: "Flink SQL & Table API",
      body: "<b>Flink SQL</b> runs ANSI-style SQL <b>continuously</b> over streaming <b>dynamic tables</b> — the result updates as data arrives. Key features: <code>WATERMARK</code> in the DDL, windowing table-valued functions (<code>TUMBLE</code>, <code>HOP</code>, <code>CUMULATE</code>), <b>temporal joins</b> (join to the dimension version valid at event time), and changelog semantics (append vs upsert/retract). The <b>Table API</b> is the language-integrated relational DSL. This is how most teams write Flink today.",
      code: { lang: "sql", src: "SELECT user_id, window_start, COUNT(*) AS clicks\nFROM TABLE(TUMBLE(TABLE clicks, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE))\nGROUP BY user_id, window_start, window_end;" }
    },
    {
      title: "Connectors & Flink CDC",
      body: "<b>Kafka</b> is the canonical source/sink (exactly-once via transactions, per-partition watermarks). <b>Flink CDC</b> (built on <b>Debezium</b>) reads the DB transaction log (binlog/WAL) of MySQL/Postgres/Oracle/Mongo and emits a <b>changelog</b> stream; its incremental-snapshot algorithm does a non-locking parallel snapshot then hands off to the log phase — full history plus live changes. Lakehouse sinks: <b>Iceberg, Delta, Paimon</b> (streaming-native). Others: JDBC, Elasticsearch, Pulsar, Kinesis."
    },
    {
      title: "Cluster: JobManager & TaskManager",
      body: "The <b>JobManager</b> coordinates: <b>Dispatcher</b> (accepts jobs, web UI), <b>ResourceManager</b> (manages slots, integrates YARN/K8s), and <b>JobMaster</b> (schedules tasks and <b>coordinates checkpoints/barriers</b>) — make it HA to survive failure. <b>TaskManagers</b> are the workers running operator subtasks in <b>task slots</b> and holding local state. A <b>slot</b> is a resource unit; with slot sharing you need roughly as many slots as the job's <b>max parallelism</b>. <b>Parallelism</b> sets throughput and partitions keyed state via key groups (which cap max parallelism for rescaling)."
    },
    {
      title: "Backpressure",
      body: "Flink uses <b>credit-based flow control</b>: a downstream task advertises available buffer credit and upstream only sends what fits. If an operator is slow, credits dry up and the slowdown <b>propagates upstream</b>, eventually throttling the source — no data loss, no unbounded buffering. The web UI's <b>backpressure/busy</b> ratios reveal the true bottleneck (often a slow sink, skewed <code>keyBy</code> key, or under-parallelized stage). Fixes: raise the bottleneck's parallelism, fix data skew, speed the sink, or enable unaligned checkpoints."
    },
    {
      title: "Flink vs Spark SS vs Kafka Streams",
      body: "<ul><li><b>Flink</b> — cluster; true streaming; ms latency; rich state, CEP, streaming CDC. Best for low-latency + big state.</li><li><b>Spark Structured Streaming</b> — cluster; micro-batch (default); second-level latency; unified batch+stream, lakehouse ETL, ML.</li><li><b>Kafka Streams</b> — a <b>library</b> in your app (no cluster); true streaming; <b>Kafka-only</b> in/out; great for microservices.</li></ul>"
    }
  ],
  flashcards: [
    { front: "What makes Flink \"stream-first\"?", back: "The streaming dataflow is the core abstraction and records are processed one at a time as they arrive; batch is a bounded stream. This yields ms latency and native event-time semantics." },
    { front: "True streaming vs Spark micro-batch?", back: "Flink runs continuous operators (per-record). Spark SS groups records into small interval-triggered batches, so latency is bounded by the batch interval." },
    { front: "Event vs ingestion vs processing time?", back: "Event = when it happened (deterministic, preferred). Ingestion = when it entered Flink. Processing = wall-clock when processed (fastest, non-deterministic)." },
    { front: "What is a watermark?", back: "A marker in the stream saying \"event time has reached T; expect no events older than T.\" It decides when a window is complete despite out-of-order data." },
    { front: "What happens to late data by default?", back: "Events with timestamp below the current watermark are dropped, unless you set allowedLateness (refine window) or route them to a side output." },
    { front: "Four window types?", back: "Tumbling (fixed, non-overlapping), Sliding/Hop (overlapping), Session (gap-based), Global (one per key, custom trigger)." },
    { front: "Keyed vs operator state?", back: "Keyed = per key after keyBy (ValueState/MapState...), rescales via key groups. Operator = per instance (e.g., Kafka offsets). Broadcast = config/rules to all instances." },
    { front: "HashMap vs RocksDB state backend?", back: "HashMap = on-heap objects, fast, small state. RocksDB = off-heap on local disk, scales to GB-TB, supports incremental checkpoints; used for big state." },
    { front: "What is a checkpoint?", back: "An automatic, periodic, consistent snapshot of all operator state to durable storage, enabling exactly-once recovery." },
    { front: "How do checkpoint barriers work?", back: "JobManager injects barriers into sources; they flow with data; an operator snapshots when it has the barrier on all inputs (alignment) and forwards it. Async barrier snapshotting." },
    { front: "Aligned vs unaligned checkpoints?", back: "Aligned waits for the barrier on all inputs (can stall under backpressure). Unaligned snapshots in-flight buffers so barriers overtake queued data, staying fast under backpressure." },
    { front: "Checkpoint vs savepoint?", back: "Checkpoint = engine-managed, periodic, for failure recovery (can be incremental, auto-deleted). Savepoint = user-triggered, self-contained, for upgrades/rescale/migration." },
    { front: "How does Flink achieve end-to-end exactly-once?", back: "Checkpoints for exactly-once state + a two-phase-commit sink (pre-commit on checkpoint, commit on completion), or idempotent upserts where 2PC isn't possible." },
    { front: "Two-phase-commit sink lifecycle?", back: "beginTransaction -> preCommit (flush staged data on barrier) -> commit (on checkpoint complete, make visible) -> abort (rollback on restore)." },
    { front: "What is FlinkCEP?", back: "A library that matches patterns across event sequences (e.g., 3 fails then a success within 5 min) using quantifiers, conditions, within, and notFollowedBy." },
    { front: "What is a temporal join in Flink SQL?", back: "Joining a fact-stream row to the version of a dimension table as of the fact's event time (e.g., the FX rate valid when the order occurred), using a versioned table." },
    { front: "How does Flink CDC deliver full + incremental data?", back: "Via Debezium: a consistent (non-locking, chunked) snapshot first, then tailing the DB transaction log for live inserts/updates/deletes as a changelog stream." },
    { front: "JobManager vs TaskManager?", back: "JobManager coordinates (Dispatcher + ResourceManager + JobMaster/checkpoint coordinator). TaskManagers are workers running operator subtasks in task slots, holding local state." },
    { front: "Parallelism vs slots?", back: "Parallelism = number of parallel operator instances. Slot = a resource unit on a TaskManager. With slot sharing you need ~ as many slots as the job's max parallelism." },
    { front: "How does Flink handle backpressure?", back: "Credit-based flow control: downstream advertises buffer credit; upstream sends only what fits; slowness propagates upstream to throttle the source. No data loss." },
    { front: "When pick Kafka Streams over Flink?", back: "When it's a lightweight Kafka-in/Kafka-out microservice and you don't want a separate cluster — Kafka Streams is a library, not a cluster." },
    { front: "Why set maxParallelism up front?", back: "Keyed state is hashed into a fixed number of key groups bounded by maxParallelism; it determines the largest parallelism you can rescale to without state migration." }
  ],
  quiz: [
    { q: "What is the fundamental difference between Flink and Spark Structured Streaming's default model?", options: ["Flink is micro-batch, Spark is streaming", "Flink processes record-at-a-time; Spark groups records into micro-batches", "Both are pure micro-batch", "Flink only does batch"], answer: 1, explain: "Flink runs continuous per-record operators; Spark SS defaults to interval-triggered micro-batches." },
    { q: "Which time semantics gives deterministic, reproducible results across replays?", options: ["Processing time", "Ingestion time", "Event time", "Wall-clock time"], answer: 2, explain: "Event time is embedded in the record, so results don't depend on when data arrives or is reprocessed." },
    { q: "A watermark of T means:", options: ["Exactly T events have arrived", "Event time has advanced to T; expect (almost) no events older than T", "The window fires every T seconds by wall clock", "T records were dropped"], answer: 1, explain: "Watermarks assert progress in event time so Flink knows when a window is complete." },
    { q: "By default, what happens to an event whose timestamp is below the current watermark?", options: ["It refires the window", "It is buffered forever", "It is dropped", "It advances the watermark backwards"], answer: 2, explain: "Late data is dropped by default unless you set allowedLateness or a side output." },
    { q: "Which window closes after a period of inactivity?", options: ["Tumbling", "Sliding", "Session", "Global"], answer: 2, explain: "Session windows are gap-based and close after the configured inactivity gap." },
    { q: "Which state backend is best for very large (GB–TB) state with incremental checkpoints?", options: ["HashMapStateBackend", "EmbeddedRocksDBStateBackend", "MemoryStateBackend only", "No backend needed"], answer: 1, explain: "RocksDB stores state off-heap on local disk and supports incremental checkpoints." },
    { q: "How are checkpoint barriers used?", options: ["They delete old state", "They are injected into sources and trigger a snapshot when received on all inputs", "They restart the job", "They rebalance partitions"], answer: 1, explain: "Barriers flow with data; an operator snapshots after barrier alignment across all inputs (async barrier snapshotting)." },
    { q: "What distinguishes a savepoint from a checkpoint?", options: ["Savepoints are automatic; checkpoints are manual", "Savepoints are user-triggered for upgrades/rescale and never auto-deleted", "They are identical", "Checkpoints can't restore state"], answer: 1, explain: "Checkpoints are engine-managed for recovery; savepoints are manual, operational, and user-owned." },
    { q: "End-to-end exactly-once with a Kafka sink relies on:", options: ["Processing time", "At-least-once delivery only", "Two-phase commit using Kafka transactions", "Disabling checkpoints"], answer: 2, explain: "The sink pre-commits on each checkpoint and commits (via Kafka transactions) once the checkpoint completes." },
    { q: "Which is FlinkCEP used for?", options: ["Storing large state", "Matching patterns across event sequences", "Managing task slots", "Serializing state to disk"], answer: 1, explain: "FlinkCEP detects sequences/patterns like 'A then B within 10 min, not C in between'." },
    { q: "A temporal join in Flink SQL joins a fact row to:", options: ["The current value of the dimension", "The dimension version valid at the fact's event time", "A random dimension row", "Only the first-ever dimension row"], answer: 1, explain: "Temporal (versioned) joins use the historically-correct dimension version as of event time." },
    { q: "How does Flink CDC combine history and live changes?", options: ["Only reads current rows", "Snapshot of the table, then tails the DB transaction log (binlog/WAL)", "Polls the table every minute", "Requires a full nightly dump"], answer: 1, explain: "Built on Debezium: a consistent snapshot then log-based changelog, seamlessly handed off." },
    { q: "Which JobManager component coordinates checkpoints?", options: ["TaskManager", "JobMaster", "The task slot", "The web UI only"], answer: 1, explain: "The JobMaster schedules tasks and coordinates checkpoints/barriers; the Dispatcher and ResourceManager handle submission and slots." },
    { q: "How does Flink propagate backpressure?", options: ["By dropping records", "Credit-based flow control that throttles upstream to the source", "By restarting the job", "By adding more batches"], answer: 1, explain: "Downstream advertises buffer credit; upstream sends only what fits, so slowness propagates upstream without data loss." },
    { q: "When is Kafka Streams a better fit than Flink?", options: ["For CEP over many sources", "For a lightweight Kafka-in/Kafka-out microservice with no separate cluster", "For huge multi-source stateful joins", "For lakehouse batch ETL"], answer: 1, explain: "Kafka Streams is a library (no cluster) and Kafka-only — ideal for embedded microservice stream logic." }
  ],
  qa: [
    { level: "basic", q: "What is Apache Flink?", a: "A distributed engine for <b>stateful stream processing</b> over unbounded and bounded streams. It's <b>stream-first</b>: records are processed one at a time as they arrive, giving ms latency and native event-time semantics, with batch modeled as a bounded stream." },
    { level: "basic", q: "How does true streaming differ from micro-batch?", a: "Flink runs <b>continuous operators</b> that emit results per-record as watermarks allow. Spark SS (by default) collects records into small <b>micro-batches</b> triggered on an interval, so latency is bounded by that interval (100s of ms to seconds)." },
    { level: "basic", q: "What are the three notions of time?", a: "<b>Event time</b> (when it happened — deterministic, preferred), <b>ingestion time</b> (when it entered Flink), and <b>processing time</b> (wall-clock when processed — fastest but non-deterministic)." },
    { level: "basic", q: "What is a watermark?", a: "A marker flowing in the stream that asserts \"event time has advanced to T; expect (almost) no events older than T.\" It lets Flink decide when a window is complete even with out-of-order data." },
    { level: "basic", q: "Name the window types.", a: "<b>Tumbling</b> (fixed, non-overlapping), <b>sliding/hopping</b> (fixed size, overlapping), <b>session</b> (gap-based, closes on inactivity), and <b>global</b> (one per key, needs a custom trigger)." },
    { level: "basic", q: "What is a checkpoint?", a: "An automatic, periodic, consistent snapshot of all operator state persisted to durable storage, enabling exactly-once recovery by restoring state and rewinding source offsets." },
    { level: "basic", q: "JobManager vs TaskManager?", a: "The <b>JobManager</b> coordinates (schedules tasks, manages resources, coordinates checkpoints). <b>TaskManagers</b> are workers that run operator subtasks in <b>task slots</b> and hold local state." },
    { level: "intermediate", q: "How do checkpoints work with barriers?", a: "The JobManager injects <b>checkpoint barriers</b> into sources. Barriers flow with the data; when an operator has the barrier on <b>all</b> inputs (<b>alignment</b>) it snapshots asynchronously and forwards the barrier. When all operators ack, the checkpoint completes. <b>Unaligned</b> checkpoints let barriers overtake buffers under backpressure." },
    { level: "intermediate", q: "Checkpoint vs savepoint?", a: "<b>Checkpoints</b> are engine-managed, periodic, optimized for fast failure recovery (can be incremental, auto-deleted). <b>Savepoints</b> are user-triggered, self-contained, and for operations — upgrades, rescaling, state migration — and are never auto-deleted." },
    { level: "intermediate", q: "Keyed vs operator state?", a: "<b>Keyed state</b> is scoped per key after keyBy (ValueState/MapState...) and auto-repartitions on rescale via key groups — used for aggregations/joins/dedup. <b>Operator state</b> is per operator instance (e.g., Kafka offsets), redistributed by even-split/union. <b>Broadcast state</b> shares rules/config to all instances." },
    { level: "intermediate", q: "HashMap vs RocksDB state backend — when to choose which?", a: "<b>HashMap</b> keeps state on the JVM heap — fastest but limited by heap and GC; good for small/medium state. <b>RocksDB</b> keeps state off-heap on local disk, scaling to GB-TB and supporting <b>incremental checkpoints</b>, at the cost of per-access serialization. Big stateful jobs use RocksDB." },
    { level: "intermediate", q: "How does Flink handle late data?", a: "Events below the current watermark are <b>dropped by default</b>. Use <b>allowedLateness</b> to keep window state longer so late events re-fire/refine the result, and/or route dropped events to a <b>side output</b> for a dead-letter path.", code: { lang: "java", src: "stream.keyBy(e -> e.userId)\n  .window(TumblingEventTimeWindows.of(Time.minutes(1)))\n  .allowedLateness(Time.seconds(30))\n  .sideOutputLateData(lateTag)\n  .aggregate(new CountAgg());" } },
    { level: "intermediate", q: "What is backpressure and how is it managed?", a: "Backpressure is a downstream operator unable to keep up. Flink uses <b>credit-based flow control</b>: downstream advertises buffer credit; upstream sends only what fits, so slowness propagates upstream to throttle the source — no data loss. The UI's backpressure/busy metrics reveal the bottleneck." },
    { level: "intermediate", q: "Difference between parallelism and slots?", a: "<b>Parallelism</b> is the number of parallel operator instances; a <b>task slot</b> is a resource unit on a TaskManager. With slot sharing, one slot hosts one subtask from each operator of a pipeline, so you need roughly as many slots as the job's max operator parallelism." },
    { level: "advanced", q: "How does Flink achieve end-to-end exactly-once?", a: "Internally, checkpoints give exactly-once <b>state</b>. End-to-end also needs a <b>two-phase-commit</b> sink: on each checkpoint the sink <b>pre-commits</b> (writes to a staged/transactional area) and only after the checkpoint completes across the whole job does it <b>commit</b> (make data visible). On failure the pending txn is <b>aborted</b> on recovery. Non-2PC sinks approximate this via idempotent upserts." },
    { level: "advanced", q: "Explain the two-phase-commit sink lifecycle.", a: "<code>beginTransaction</code> (per checkpoint) -> <code>preCommit</code> (flush staged data on the barrier) -> <code>commit</code> (on notifyCheckpointComplete, make visible) -> <code>abort</code> (roll back pending txns on restore). Implemented by TwoPhaseCommitSinkFunction or the unified Sink Committer/GlobalCommitter." },
    { level: "advanced", q: "How does keyed state rescale when parallelism changes?", a: "Keyed state is hashed into a fixed number of <b>key groups</b>, bounded by <b>maxParallelism</b> (set at job creation). On rescale, whole key groups are reassigned to new subtasks and reloaded from the checkpoint/savepoint — so you must set an adequate maxParallelism up front; changing it needs a state migration." },
    { level: "advanced", q: "What are unaligned checkpoints and when do you use them?", a: "With aligned checkpoints, an operator waits for the barrier on all inputs before snapshotting — under heavy backpressure this stalls and times out. <b>Unaligned</b> checkpoints snapshot <b>in-flight buffers</b> along with state so the barrier can overtake queued data, keeping checkpoint duration bounded under backpressure, at the cost of larger checkpoints." },
    { level: "advanced", q: "How do temporal joins work in Flink SQL?", a: "A <b>temporal (versioned) join</b> joins each fact-stream row to the dimension version valid <b>as of the fact's event time</b> (e.g., the FX rate when the order occurred). It relies on a versioned table (primary key + event-time watermark), avoiding the skew of joining against the dimension's current value." },
    { level: "advanced", q: "How does Flink CDC deliver full-then-incremental data?", a: "Built on <b>Debezium</b>, it first takes a consistent <b>snapshot</b> of the table, then tails the DB <b>transaction log</b> (binlog/WAL) for live inserts/updates/deletes as a changelog. The incremental-snapshot algorithm chunks and parallelizes the snapshot <b>without locking</b> the source, then hands off to the log phase — history plus live changes with exactly-once." },
    { level: "scenario", q: "Your job's checkpoints are timing out under load. What do you investigate?", a: "Check the UI for <b>backpressure</b> to find the bottleneck operator and the checkpoint duration breakdown (alignment vs async). Likely fixes: enable <b>unaligned checkpoints</b> and/or raise the bottleneck's <b>parallelism</b>; address <b>data skew</b> (hot key in keyBy) by salting; speed up or parallelize a slow <b>sink</b>; switch huge state to <b>RocksDB with incremental checkpoints</b>. Raising the timeout is a last resort." },
    { level: "scenario", q: "Results are duplicated after a job restart. How do you reason about it?", a: "Confirm checkpointing is enabled in <b>EXACTLY_ONCE</b> mode. Output duplicates usually mean the <b>sink isn't transactional</b> — use a <b>2PC</b> sink (Kafka transactions, file stage-rename) or make writes <b>idempotent upserts</b> keyed by a business key. Verify the source can rewind offsets (Kafka does), and set downstream Kafka consumers to <code>read_committed</code>." },
    { level: "scenario", q: "You must upgrade a stateful job with a schema change. Walk through it.", a: "Trigger a <b>savepoint</b> and <code>stop</code> the job. Ensure state schema evolution is compatible (Flink supports POJO/Avro evolution) and assign stable <b>operator UIDs</b> so state maps correctly. Deploy the new jar with <code>--fromSavepoint</code>, using <code>--allowNonRestoredState</code> if operators were removed. Test on staging first and keep the savepoint as a rollback point." },
    { level: "scenario", q: "When would you pick Kafka Streams or Spark over Flink?", a: "<b>Kafka Streams</b> for a lightweight <b>Kafka-in/Kafka-out microservice</b> with no separate cluster (it's a library). <b>Spark Structured Streaming</b> for a <b>unified batch + streaming</b> engine when you're invested in Spark/lakehouse ETL and ML and second-level latency is fine. <b>Flink</b> for the lowest latency, large keyed state, CEP, and streaming CDC." },
    { level: "scenario", q: "How would you build real-time fraud detection on card transactions?", a: "Ingest transactions and logins from <b>Kafka</b> with per-partition watermarks. Use <b>FlinkCEP</b> for sequence rules (probe charge then large charge; 3 fails then success) and <b>KeyedProcessFunction + ValueState + event-time timers</b> for stateful heuristics with auto state expiry. Checkpoint EXACTLY_ONCE on <b>RocksDB</b>, emit alerts via a <b>transactional Kafka sink</b>, and push features to Redis with idempotent upserts. Broadcast a rules stream so thresholds change without redeploy." },
    { level: "scenario", q: "How do you replicate an operational DB into a lakehouse in near real time?", a: "Use <b>Flink CDC (mysql-cdc)</b> for a non-locking incremental snapshot then binlog tailing, and write <b>upserts/deletes</b> into <b>Paimon/Iceberg</b> tables via an upsert sink keyed by primary key, with checkpoints for exactly-once. Downstream <b>dbt/Snowflake or Spark</b> run historical models on the same tables — a continuously fresh bronze layer with full history plus live changes." }
  ],
  scenarios: [
    {
      title: "Real-time fraud scoring",
      problem: "A payments platform must flag suspicious transactions within ~100 ms — a tiny probe charge followed by a large one on the same card, or 3 failed logins then a success — and never miss or double-count during failures.",
      solution: "Ingest transactions and logins from Kafka with per-partition watermarks. Use FlinkCEP for pattern rules and KeyedProcessFunction + ValueState + event-time timers for stateful heuristics with auto state expiry. Enable checkpointing (EXACTLY_ONCE) on RocksDB (incremental). Emit alerts to Kafka via a transactional two-phase-commit sink (consumers read_committed) and push features to Redis via idempotent upserts. Broadcast a rules stream so analysts change thresholds without redeploying.",
      stack: ["Kafka", "Flink CEP + DataStream", "RocksDB", "Redis"]
    },
    {
      title: "Streaming CDC into a lakehouse",
      problem: "Analysts need a near-real-time replica of operational MySQL tables in the lake — including deletes — without nightly full dumps.",
      solution: "Use Flink CDC (mysql-cdc) for a non-locking incremental snapshot then binlog tailing, emitting a changelog. Write upserts/deletes into Paimon/Iceberg tables via an upsert sink keyed by primary key, with checkpoints giving exactly-once. dbt/Snowflake or Spark then run historical models on the same tables — a continuously fresh bronze layer with full history plus live changes.",
      stack: ["MySQL", "Flink CDC (Debezium)", "Paimon/Iceberg", "dbt/Snowflake"]
    },
    {
      title: "Sessionization & live product metrics",
      problem: "Product wants live funnel and session metrics (sessions = 30-min inactivity), tolerant of out-of-order mobile events, feeding a sub-second dashboard.",
      solution: "Define a Flink SQL source on Kafka with a WATERMARK (10s out-of-orderness). Use session windows for sessions and CUMULATE windows for running funnel counts, with allowed lateness plus a side output for very-late events. Sink aggregates to ClickHouse/Pinot for the dashboard. Airflow orchestrates a batch backfill of the same metrics from the lake for lambda-style reconciliation.",
      stack: ["Kafka", "Flink SQL", "ClickHouse/Pinot", "Airflow"]
    },
    {
      title: "Real-time ML feature pipeline with temporal enrichment",
      problem: "An online model needs features that join a click stream to slowly-changing dimension data as of event time (e.g., the user's plan tier at the moment), delivered exactly-once to an online store.",
      solution: "Maintain a versioned dimension table (CDC from the users DB) and use a Flink SQL temporal join to enrich each event with the correct historical version. Compute rolling features with sliding windows. Write to an online store (Redis/DynamoDB) via idempotent upserts and mirror to an offline store (Iceberg) for training/serving parity. RocksDB checkpoints guarantee no lost/duplicated features.",
      stack: ["Flink SQL (temporal join + CDC)", "Kafka", "Redis/DynamoDB", "Iceberg"]
    }
  ]
});
