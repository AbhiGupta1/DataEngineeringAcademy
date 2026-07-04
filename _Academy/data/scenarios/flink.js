window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "flink",
    level: "beginner",
    title: "Event time vs processing time for daily counts",
    problem: "You count events per calendar day from a Kafka topic. Mobile clients buffer offline and flush hours later, and you sometimes reprocess a day after a bug fix. Using <b>processing time</b>, a reprocessed day gives different totals every run and yesterday's late events land in today's bucket. Which time semantics do you use, and why?",
    solution: "Use <b>event time</b> with the timestamp embedded in each record. Processing time (wall-clock at the operator) is the fastest but is <b>non-deterministic</b>: replays and late arrivals move events into the wrong day. Event time is <b>deterministic and reproducible</b> — the same input always yields the same daily totals regardless of when it's processed. Assign a <code>WatermarkStrategy</code> with a timestamp assigner so windows fire on event time, not the clock. Reserve processing time for cases where you genuinely want \"now\" semantics (e.g., a liveness heartbeat) and don't care about replay correctness.",
    stack: ["Flink", "Kafka"]
  },
  {
    topic: "flink",
    level: "beginner",
    title: "What a watermark actually asserts",
    problem: "A teammate says \"set the watermark to 5 seconds so we don't lose data.\" Your stream is out-of-order by up to 30 seconds during traffic spikes. With a <code>boundedOutOfOrderness(5s)</code> strategy, windows are firing before all events arrive and counts look low. What is the watermark really doing, and what's the fix?",
    solution: "A watermark asserts \"<b>event time has advanced to T; expect (almost) no events older than T</b>\" — it's a promise about completeness, not a buffer. With 5s out-of-orderness, Flink declares a window complete 5s after its end, so anything arriving in the 5–30s tail is <b>late and dropped by default</b>. The lag is a direct trade: a larger bound (e.g., <code>ofSeconds(30)</code>) captures more stragglers but delays results by 30s. Size the bound to your real out-of-orderness (measure the p99 delay), and add a <b>side output</b> to observe how much is still late rather than guessing.",
    stack: ["Flink"]
  },
  {
    topic: "flink",
    level: "beginner",
    title: "Choosing a window type",
    problem: "Three asks land on your desk: (1) exact per-minute click counts for billing, (2) a 5-minute moving average refreshed every minute for a dashboard, (3) user sessions that end after 30 minutes of inactivity. Which window type serves each?",
    solution: "Match the window to the shape of the question:<ul><li><b>Tumbling</b> (1 min, non-overlapping) for per-minute billing counts — each event belongs to exactly one window, so totals are exact and non-double-counted.</li><li><b>Sliding/hopping</b> (size 5 min, slide 1 min) for the moving average — overlapping windows give a value that refreshes every minute.</li><li><b>Session</b> (30-min inactivity gap) for sessions — the window closes only after the gap elapses with no events for that key.</li></ul>All three are <b>keyed</b> (<code>keyBy(userId)</code>) so each key aggregates independently and in parallel. Picking a sliding window for billing would double-count events across overlapping windows.",
    stack: ["Flink"]
  },
  {
    topic: "flink",
    level: "beginner",
    title: "Keyed state for per-user deduplication",
    problem: "An at-least-once upstream occasionally re-delivers the same event. You must drop duplicates per user based on an <code>eventId</code>, in a streaming job that runs forever. Where do you keep the \"seen\" set, and what's the trap?",
    solution: "Use <b>keyed state</b> after <code>keyBy(userId)</code> — a <code>MapState&lt;eventId, seen&gt;</code> or <code>ValueState</code> scoped per user, so each parallel subtask only holds its keys' state and it repartitions correctly on rescale via key groups. The trap is <b>unbounded state growth</b>: a naive \"remember every eventId forever\" set balloons to TB and eventually OOMs or blows up checkpoints. Bound it with <b>state TTL</b> (e.g., expire eventIds after the max plausible duplicate window, say 24h) so the dedup set stays finite. Back it with RocksDB if the per-key set is large.",
    stack: ["Flink", "RocksDB"]
  },
  {
    topic: "flink",
    level: "beginner",
    title: "HashMap vs RocksDB state backend",
    problem: "Job A holds a few hundred MB of state and needs the lowest possible latency. Job B holds ~800 GB of keyed state and keeps hitting GC pauses and heap limits on the HashMap backend. Which state backend for each?",
    solution: "Use <b>HashMapStateBackend</b> for Job A: state lives as objects on the JVM heap, giving the fastest access with no serialization per read — ideal for small/medium state where it fits in heap. Use <b>EmbeddedRocksDBStateBackend</b> for Job B: state is stored <b>off-heap on local disk</b>, scaling to GB–TB and sidestepping GC pressure, plus it supports <b>incremental checkpoints</b> (only changed SST files ship each checkpoint). The cost is per-access serialization, so RocksDB is slightly slower per operation. Note the backend is separate from checkpoint <i>storage</i> (S3/HDFS) — you still configure durable storage regardless.",
    stack: ["Flink", "RocksDB", "S3"]
  },
  {
    topic: "flink",
    level: "beginner",
    title: "Checkpoint vs savepoint",
    problem: "Ops asks two things: \"how does the job recover automatically if a TaskManager dies?\" and \"how do we deploy version 2 of the job without losing state?\" A junior engineer wants to use the same mechanism for both. Are they the same thing?",
    solution: "No — they serve different masters. A <b>checkpoint</b> is <b>engine-managed and periodic</b>, optimized for fast automatic failure recovery: on a crash Flink restores the latest checkpoint's state and rewinds source offsets. It can be incremental and is auto-deleted. A <b>savepoint</b> is <b>manually triggered</b>, self-contained, and never auto-deleted — it's the operational tool for upgrades, rescaling, and state migration. To deploy v2: take a savepoint, <code>stop</code>, then <code>run --fromSavepoint</code> with the new jar. Assign stable <b>operator UIDs</b> so state maps to the right operators across versions.",
    stack: ["Flink", "S3"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "flink",
    level: "intermediate",
    title: "Late data: allowedLateness vs side output",
    problem: "Product wants live per-minute funnel counts on a sub-second dashboard, but ~2% of mobile events arrive up to 10 minutes late. Dropping them silently understates conversions; waiting 10 minutes to fire every window kills freshness. Design the late-data handling.",
    solution: "Split freshness from completeness. Set a modest watermark bound (e.g., 10s out-of-orderness) so windows fire fast and the dashboard stays live, then add <b>allowedLateness</b> (e.g., 10 min) so late events <b>re-fire and refine</b> the already-emitted window result — the sink upserts the corrected count. Route anything still beyond that to a <b>side output</b> (dead-letter) so you can measure and reconcile rather than lose it silently. Keep the sink <b>idempotent/upsert</b>-keyed on <code>(userId, windowStart)</code> so refinements overwrite cleanly. The gotcha: allowedLateness keeps window state alive longer, so bound it — don't set it to hours on a high-cardinality key.",
    stack: ["Flink SQL", "Kafka", "ClickHouse/Pinot"]
  },
  {
    topic: "flink",
    level: "intermediate",
    title: "Idle Kafka partitions stall the watermark",
    problem: "You consume a Kafka topic where a few partitions carry data and others go quiet at night. Your event-time windows stop firing during quiet periods — output freezes even though live partitions keep producing. What's happening and how do you fix it?",
    solution: "The <b>watermark of an operator is the minimum across its input partitions</b>. An idle partition never advances its watermark, so it pins the global watermark and windows never complete. Enable <code>withIdleness(Duration.ofSeconds(30))</code> on the <code>WatermarkStrategy</code> so a partition that's silent for 30s is marked idle and excluded from the min calculation, letting the active partitions drive progress. Beware over-aggressive idleness: if a \"idle\" partition later delivers old events, they may be late — so tune the timeout above your normal inter-message gap and keep a side output for stragglers.",
    stack: ["Flink", "Kafka"]
  },
  {
    topic: "flink",
    level: "intermediate",
    title: "Exactly-once alerts to a Kafka sink",
    problem: "A fraud pipeline emits alerts to a Kafka topic. After a job restart, downstream consumers occasionally see duplicate alerts. Checkpointing is on in EXACTLY_ONCE mode and the Kafka <i>source</i> rewinds correctly. Why the dupes, and how do you get true end-to-end exactly-once?",
    solution: "Checkpoints only give exactly-once <b>state</b> internally; the duplicates come from the <b>sink</b>. Use the transactional Kafka sink with <b>two-phase commit</b>: it <code>beginTransaction</code>, <b>pre-commits</b> on each checkpoint barrier, and only <b>commits</b> (makes records visible) once the checkpoint completes across the whole job; on failure the pending txn is <b>aborted</b> on recovery. Critically, downstream consumers must set <code>isolation.level=read_committed</code> or they'll read uncommitted (and later rolled-back) records. Also set a stable <code>transactional.id</code> prefix and mind the transaction timeout vs checkpoint interval — if a txn times out before commit, you lose data.",
    stack: ["Flink", "Kafka"]
  },
  {
    topic: "flink",
    level: "intermediate",
    title: "Streaming CDC into an Iceberg lakehouse",
    problem: "Analysts need a near-real-time replica of operational MySQL tables — including deletes — in Iceberg, without nightly full dumps or locking the production DB. Design the pipeline.",
    solution: "Use <b>Flink CDC (mysql-cdc)</b>, which runs a <b>non-locking incremental snapshot</b> (chunked, parallel) and then seamlessly hands off to <b>binlog tailing</b>, emitting a full changelog stream (inserts/updates/deletes). Write to <b>Iceberg</b> via an <b>upsert sink keyed on primary key</b> so updates and deletes apply correctly, with checkpoints providing exactly-once. Iceberg's row-level deletes (merge-on-read) handle the CDC deletes; schedule periodic <b>compaction</b> to keep small files and delete files in check. Downstream dbt/Snowflake/Spark read the same Iceberg tables — a continuously fresh bronze layer with full history plus live changes.",
    stack: ["MySQL", "Flink CDC (Debezium)", "Iceberg", "dbt/Snowflake"]
  },
  {
    topic: "flink",
    level: "intermediate",
    title: "Temporal join for as-of-event-time enrichment",
    problem: "You enrich an orders stream with an FX rate to compute revenue in USD. A naive join to the <i>current</i> rates table gives wrong numbers for reprocessed/late orders (it uses today's rate for a week-old order). How do you join correctly?",
    solution: "Use a <b>temporal (versioned) join</b> in Flink SQL: join each order to the FX-rate version <b>valid as of the order's event time</b>, not the current value. Model rates as a versioned table (primary key = currency, an event-time attribute + <code>WATERMARK</code>), and write <code>FOR SYSTEM_TIME AS OF orders.order_time</code>. Flink keeps the rate history in state and picks the correct historical version, so replays and late orders are deterministic. The gotcha: the versioned table needs a proper primary key and watermark, and its state is bounded by how far back your watermarks allow — don't expect it to remember rates from years ago unless state TTL permits.",
    stack: ["Flink SQL", "Kafka", "CDC"]
  },
  {
    topic: "flink",
    level: "intermediate",
    title: "Sessionization with a reconciliation backfill",
    problem: "Product wants live session metrics (session = 30-min inactivity gap) tolerant of out-of-order mobile events, plus a guarantee that end-of-day totals exactly match a trusted number for billing. Streaming alone drifts slightly from late/dropped events. Design it.",
    solution: "Run a <b>Flink SQL</b> job over a Kafka source with a <code>WATERMARK</code> (e.g., 10s), using <b>session windows</b> for sessions and <b>CUMULATE</b> windows for running funnel counts, with allowed lateness plus a side output for very-late events. Sink live aggregates to <b>ClickHouse/Pinot</b> for the sub-second dashboard. Because streaming can drop the extreme tail, add an <b>Airflow</b>-orchestrated nightly <b>batch backfill</b> that recomputes the same metrics from the lake (lambda-style) and overwrites the day's official totals — the stream serves freshness, the batch serves correctness. Keep both computations sharing the same window/session logic to avoid divergence.",
    stack: ["Kafka", "Flink SQL", "ClickHouse/Pinot", "Airflow"]
  },
  {
    topic: "flink",
    level: "intermediate",
    title: "Broadcast state for hot-swappable rules",
    problem: "A fraud team wants to change scoring thresholds and add block rules dozens of times a day, currently requiring a job redeploy each time (minutes of downtime, lost momentum). How do you let them change rules live without restarting the job?",
    solution: "Model rules as a <b>second stream</b> (from a Kafka rules topic or a CDC feed off a rules table) and connect it via <b>broadcast state</b>: every parallel instance of the scoring operator receives every rule update and stores it in a <code>MapState</code> broadcast descriptor. The main transaction stream is processed with a <code>KeyedBroadcastProcessFunction</code> that reads the latest broadcast rules per event — no redeploy, no savepoint dance. Because broadcast state is replicated to all instances, keep it <b>small</b> (rules, not big lookup tables). Version the rules and log which rule fired so decisions are auditable and reproducible.",
    stack: ["Flink", "Kafka"]
  },
  {
    topic: "flink",
    level: "intermediate",
    title: "Flink vs Spark Structured Streaming",
    problem: "A new project ingests Kafka, does a stateful 5-minute windowed aggregation, and lands results in Iceberg. The team already runs Spark for their nightly lakehouse ETL and asks: do we really need Flink, or can Spark Structured Streaming do this? Decide with justification.",
    solution: "Both can do windowed aggregations to Iceberg with exactly-once. Pick by the <b>latency and state</b> requirements. If a <b>few-second</b> end-to-end latency is fine and the win is <b>one engine for batch + streaming</b> plus existing Spark/lakehouse investment, <b>Spark Structured Streaming</b> (micro-batch) is the pragmatic choice — less operational surface, reuse of skills. Choose <b>Flink</b> when you need <b>ms latency</b>, <b>large keyed state</b> (RocksDB, incremental checkpoints), CEP, streaming CDC, or true per-record event-time semantics that micro-batch handles more coarsely. For a plain 5-min window with second-level latency and an existing Spark shop, Flink is often over-engineering — don't add a cluster you must staff unless the latency/state case demands it.",
    stack: ["Flink", "Spark Structured Streaming", "Kafka", "Iceberg"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "flink",
    level: "advanced",
    title: "Checkpoints timing out under backpressure",
    problem: "A large stateful job (600 GB RocksDB state) starts failing checkpoints — durations climb past the 10-minute timeout during peak traffic, and repeated failures eventually crash the job. The UI shows a downstream operator at 100% busy. Walk through diagnosis and fix.",
    solution: "First read the checkpoint stats: split <b>sync/async</b> snapshot time from <b>alignment</b> time. High alignment time under backpressure is the classic culprit — the barrier can't pass a busy operator, so it stalls behind in-flight buffers. Fixes, in order:<ul><li>Enable <b>unaligned checkpoints</b> so barriers overtake queued buffers, bounding checkpoint duration under backpressure (cost: larger checkpoints).</li><li>Confirm <b>incremental checkpoints</b> are on for RocksDB so you ship only changed SST files, not 600 GB each time.</li><li>Attack the real bottleneck the busy operator reveals — raise its <b>parallelism</b>, or if it's a slow sink, parallelize/batch it.</li></ul>Raising the timeout only masks the symptom; use it as a last resort after removing the backpressure.",
    stack: ["Flink", "RocksDB", "S3"]
  },
  {
    topic: "flink",
    level: "advanced",
    title: "Hot-key skew starving one subtask",
    problem: "You <code>keyBy(merchantId)</code> to aggregate transactions, but one mega-merchant is 40% of traffic. That key's subtask runs at 100% busy while the rest idle, throughput collapses, and checkpoints lag. Raising overall parallelism doesn't help. Why, and what do you do?",
    solution: "All records for a single key hash to <b>one</b> subtask, so a hot key can't be parallelized by adding slots — the skew is intrinsic to the key. Use a <b>two-phase (local/global) aggregation with key salting</b>: <code>keyBy(merchantId, salt)</code> where <code>salt = hash(record) % N</code> to spread the mega-merchant across N subtasks for a <b>partial</b> aggregate, then a second <code>keyBy(merchantId)</code> to <b>combine</b> the partials. For pure counts/sums this is exact; for holistic metrics (distinct counts) use a mergeable sketch (HLL) in the partial stage. Only salt the hot keys (detect them) so you don't inflate state for the long tail. This is the streaming analogue of a salted skew-join in Spark.",
    stack: ["Flink", "Kafka"]
  },
  {
    topic: "flink",
    level: "advanced",
    title: "Rescaling blocked by maxParallelism",
    problem: "Traffic tripled and you need to raise a stateful job's parallelism from 32 to 128 to keep up. You restore from a savepoint at the new parallelism and Flink refuses — or you discover you <i>can't</i> go past a ceiling. What went wrong, and how do you avoid it next time?",
    solution: "Keyed state is hashed into a fixed number of <b>key groups</b>, and that count is bounded by <b>maxParallelism</b>, set at <b>job creation</b> and baked into the savepoint. You can only rescale up to maxParallelism; if it was left at (or defaulted near) 32-ish, 128 is impossible without a <b>state migration</b>. On rescale, whole key groups are reassigned to new subtasks and reloaded — cheap if maxParallelism was set generously. The fix now: use the State Processor API or a re-key migration to rewrite state under a higher maxParallelism. The lesson: set <b>maxParallelism</b> deliberately up front (e.g., 720 or 1024) — high enough to grow into, since it's effectively immutable and slightly overshooting only marginally increases metadata.",
    stack: ["Flink", "S3"]
  },
  {
    topic: "flink",
    level: "advanced",
    title: "Zero-downtime schema-evolution upgrade",
    problem: "You must ship v2 of a stateful job that adds a field to a state POJO and removes one operator entirely, with minimal downtime and a safe rollback. A careless deploy could orphan state or fail to restore. Walk through the upgrade.",
    solution: "Take a <b>savepoint</b> and <code>flink stop --savepointPath</code> to get a clean, self-contained snapshot. Ensure <b>state schema evolution</b> is compatible — Flink evolves POJO/Avro state (added/removed fields) as long as serializers are compatible; validate on staging first. Assign <b>stable operator UIDs</b> to every stateful operator so state maps to the right operator across versions — without UIDs Flink can't match state and restore fails. Deploy v2 with <code>run --fromSavepoint</code> plus <code>--allowNonRestoredState</code> so the removed operator's orphaned state is dropped rather than aborting the restore. Keep the savepoint as your <b>rollback</b> point — if v2 misbehaves, restart v1 from the same savepoint.",
    stack: ["Flink", "S3"]
  },
  {
    topic: "flink",
    level: "advanced",
    title: "Debugging duplicates after restart across the whole path",
    problem: "After every job restart, an Iceberg table and a downstream Kafka topic both show duplicated rows. Checkpointing is on. You need to reason from symptom to root cause across sources, state, and sinks — not just flip a flag. How do you diagnose?",
    solution: "Duplicates after restart mean <b>replay produced output that was already emitted</b> — so isolate which stage isn't transactional. Check three links:<ul><li><b>Source</b>: can it rewind to the checkpointed offset? Kafka can; a non-replayable source breaks exactly-once entirely.</li><li><b>Mode</b>: confirm <code>EXACTLY_ONCE</code> checkpointing, not at-least-once.</li><li><b>Sinks</b>: each sink needs <b>2PC or idempotency</b>. The Kafka sink must be transactional with consumers on <code>read_committed</code>; the Iceberg sink commits files atomically on checkpoint completion — if it's committing per-record or per-batch outside the checkpoint, replayed records re-append.</li></ul>The usual root cause is a sink that publishes before the checkpoint completes. Fix with a transactional/2PC sink, or make writes <b>idempotent upserts</b> keyed on a business key so replays overwrite instead of duplicate.",
    stack: ["Flink", "Kafka", "Iceberg"]
  },
  {
    topic: "flink",
    level: "advanced",
    title: "Real-time ML features with temporal enrichment, exactly-once to two stores",
    problem: "An online model needs features that join a click stream to a slowly-changing dimension <b>as of event time</b> (the user's plan tier at the moment of the click), delivered <b>exactly-once</b> to a low-latency online store for serving and mirrored to an offline store for training — with train/serve parity and no lost or duplicated features under failure.",
    solution: "Maintain a <b>versioned dimension table</b> fed by <b>CDC</b> from the users DB, and use a Flink SQL <b>temporal join</b> so each click is enriched with the historically-correct plan tier — this is what prevents label leakage and train/serve skew. Compute rolling features with sliding windows on <b>RocksDB</b> (incremental checkpoints) for the large keyed state. Write to the <b>online store</b> (Redis/DynamoDB) via <b>idempotent upserts</b> keyed on <code>(userId, featureVersion)</code> — 2PC isn't available there, so idempotency delivers effective exactly-once — and mirror the same feature rows to an <b>offline store (Iceberg)</b> for training, guaranteeing parity because both come from one computation. Checkpoints ensure a restart replays without losing or duplicating features; the upsert semantics absorb any replay.",
    stack: ["Flink SQL (temporal join)", "CDC", "Redis/DynamoDB", "Iceberg"]
  }
);
