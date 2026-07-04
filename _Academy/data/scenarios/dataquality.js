window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "dataquality",
    level: "beginner",
    title: "Green pipeline, wrong numbers",
    problem: "Your nightly Airflow DAG is all-green every morning, but Finance reports revenue was overstated 8x for three days before anyone noticed — a partner started sending <code>amount</code> in cents. Orchestration said the job ran. What layer was missing, and where do you add it?",
    solution: "Orchestration proves <b>the job ran</b>; it says nothing about whether <b>the data is right</b>. You need a <b>data-quality gate</b> as a distinct step. Add a range/validity Expectation on <code>amount</code> (e.g. daily median within a learned band) plus an aggregate reconciliation vs. the prior day, run as an Airflow task that <code>raise</code>s on failure so the load halts. <b>Gotcha:</b> a null check alone would never catch this — the values were present and non-null, just 100x wrong; you need a <b>range/distribution</b> check, not just completeness.",
    stack: ["Airflow", "Great Expectations"]
  },
  {
    topic: "dataquality",
    level: "beginner",
    title: "Pick the right DQ dimension",
    problem: "In an <code>orders</code> table, <code>order_total</code> sometimes doesn't equal <code>SUM(line_items.amount)</code>, some <code>status</code> values are <code>PAID</code>/<code>paied</code>/<code>P</code> instead of the agreed enum, and some <code>order_id</code>s repeat. Name the DQ dimension each violates and the GX/dbt check for it.",
    solution: "Three distinct dimensions: <ul><li><b>Consistency</b> — <code>order_total == SUM(lines)</code>; a cross-column/cross-table reconciliation (GX <code>expect_multicolumn_...</code> or a dbt singular test with a JOIN).</li><li><b>Validity</b> — <code>status</code> must conform to an enum; <code>expect_column_values_to_be_in_set</code> / dbt <code>accepted_values</code>.</li><li><b>Uniqueness</b> — <code>order_id</code> repeats; <code>expect_column_values_to_be_unique</code> / dbt <code>unique</code>.</li></ul> <b>Gotcha:</b> people reflexively reach for null checks (completeness), but none of these are missing-data problems — matching the symptom to the right dimension picks the right check.",
    stack: ["Great Expectations", "dbt"]
  },
  {
    topic: "dataquality",
    level: "beginner",
    title: "Freshness the build can't see",
    problem: "The nightly dbt build passes every test, yet the CEO dashboard shows yesterday's numbers because an upstream source stopped landing and dbt just re-ran on stale data. Your content tests all passed. How do you catch this?",
    solution: "dbt tests validate <b>content</b>, not <b>arrival</b> — if the source is stale, the marts are internally consistent but old. Add <b>freshness monitoring</b>: <code>dbt source freshness</code> (or a Soda <code>freshness(updated_at) &lt; 6h</code> check) that compares <code>max(updated_at)</code> against the SLA, and run it <b>independently</b> of the build so it fires even when the build didn't. Alert the dashboard owner, not just the data team. <b>Gotcha:</b> putting the freshness check inside the same DAG that's broken means it may never run — decouple it.",
    stack: ["dbt", "Soda", "Snowflake"]
  },
  {
    topic: "dataquality",
    level: "beginner",
    title: "Your first Expectation Suite",
    problem: "You're handed a raw <code>customers</code> table and told to 'add data quality.' Someone suggests writing one giant assertion that checks everything. Why is that wrong, and what's the minimal correct GX structure to start with?",
    solution: "DQ is expressed as many small, <b>independent</b> Expectations grouped into a <b>Suite</b>, not one monolith — each returns pass/fail plus observed metrics, so you learn <i>which</i> rule failed and <i>by how much</i>. Start with the cheap, high-value ones: <code>expect_column_values_to_not_be_null</code> on the PK, <code>expect_column_values_to_be_unique</code> on <code>customer_id</code>, and <code>expect_column_values_to_be_in_set</code> on <code>country</code>. Store the Suite as JSON in git so 'correct' is versioned. <b>Gotcha:</b> a single mega-check gives you one useless boolean and no diagnostics.",
    stack: ["Great Expectations"]
  },
  {
    topic: "dataquality",
    level: "beginner",
    title: "Circuit breaker vs. quarantine",
    problem: "Two pipelines: (a) a finance ledger load where a broken foreign key must never reach the warehouse, and (b) a clickstream load of 200M rows/day where 0.05% of rows have a malformed <code>user_agent</code> but you can't drop the whole day. Which failure-handling pattern for each?",
    solution: "(a) <b>Circuit breaker</b> — a hard gate that <code>raise</code>s and halts the pipeline so no bad row propagates; integrity-critical data is all-or-nothing. (b) <b>Quarantine (dead-letter)</b> — route the 0.05% failing rows to a side table, let clean rows continue, then alert. Halting a 200M-row load for 100k bad rows would cause more downtime than the bad rows themselves. <b>Gotcha:</b> the right choice is driven by <i>blast radius and severity</i>, not a blanket policy — use blocking Suites for integrity, warning+quarantine Suites for noisy edge cases.",
    stack: ["Great Expectations", "Airflow"]
  },
  {
    topic: "dataquality",
    level: "beginner",
    title: "The cheapest place to reject bad data",
    problem: "A structurally invalid feed (wrong column order, a string where an int belongs) currently makes it all the way into finance marts before a dbt test fails. Rerunning costs 40 minutes of warehouse compute. Where should this have been caught, and why there?",
    solution: "At <b>ingest</b> — the cheapest place to reject structurally bad data. Enforce schema + types + validity at the boundary (schema registry on a Kafka feed, Delta/warehouse schema-on-write, or a GX Checkpoint on the raw landing zone) so garbage never enters the warehouse. The cost of a bad row grows the further it travels: rejecting at ingest costs nothing downstream; catching it in marts means re-running everything. <b>Gotcha:</b> still keep the transform-layer test as defense-in-depth — but the <i>primary</i> gate belongs at the front door.",
    stack: ["Great Expectations", "dbt", "Snowflake"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "dataquality",
    level: "intermediate",
    title: "Ingest circuit breaker: Kafka → S3 → Snowflake",
    problem: "A Kafka topic sinks hourly to S3 as Parquet, then a Snowflake COPY loads it. Occasionally an upstream producer ships malformed events (missing keys, bad enums) that corrupt the warehouse. Design the gate so bad hours never load but clean hours flow automatically.",
    solution: "Two layers. <b>At the boundary:</b> enforce an Avro schema in the Confluent <b>schema registry</b> so structurally broken events are rejected on produce and routed to a dead-letter topic. <b>On landing:</b> an Airflow <code>@hourly</code> DAG runs a GX Checkpoint (Spark Datasource over the S3 Parquet) asserting completeness, enum validity, and a <b>volume band vs. the prior 24h</b>. On failure the task <code>raise</code>s — the circuit breaker — so the Snowflake COPY never runs; Slack alerts fire and Data Docs update. <b>Why here:</b> schema-level breakage is caught upstream for free; value/volume anomalies (which the registry can't see) are caught just before load, keeping the warehouse clean while clean hours proceed untouched.",
    stack: ["Kafka", "Schema Registry", "Spark", "Great Expectations", "Airflow", "Snowflake"]
  },
  {
    topic: "dataquality",
    level: "intermediate",
    title: "Transform-layer gates with dbt + Elementary",
    problem: "A dbt project builds finance marts on Snowflake. Duplicate business keys and broken FKs occasionally slip through, and stakeholders discover it from wrong dashboards. You want both to <i>gate</i> the build and to catch anomalies you didn't write tests for. How?",
    solution: "Add dbt tests on models: <code>unique</code>/<code>not_null</code> on keys, <code>relationships</code> for FKs, <code>accepted_values</code> for enums, <code>dbt-expectations</code> for ranges, and <code>contract: enforced: true</code> for schema. <code>dbt build</code> runs models and tests together, so a failing test <b>fails the build</b> — bad marts aren't promoted. Then layer <b>Elementary</b> for observability: it persists test results and table metrics over time, surfaces freshness/volume anomalies, and renders a report. <b>Why both:</b> dbt tests catch the failures you predicted; Elementary catches the unknown-unknowns — closing the gap between explicit rules and learned baselines without leaving the dbt/Snowflake stack.",
    stack: ["dbt", "dbt-expectations", "Elementary", "Snowflake", "Airflow"]
  },
  {
    topic: "dataquality",
    level: "intermediate",
    title: "Big-data validation on Spark with Deequ + quarantine",
    problem: "A daily 5-billion-row event table on Spark must be validated without blowing up runtime, and you can't discard a whole day for a few bad rows. Running a dozen separate GX scans over it would take hours. What's the approach?",
    solution: "Use <b>PyDeequ</b> to compute completeness, uniqueness, and range constraints in a <b>single distributed pass</b> — far cheaper than many separate scans over billions of rows. Rows failing hard rules are <b>quarantined</b> to a dead-letter Delta table; clean rows continue to the curated table. Deequ's <b>metric repository</b> stores per-day metrics so you can anomaly-detect volume/null-rate drift over time. A summary Checkpoint result gates the publish step, while the bulk flows via quarantine rather than an all-or-nothing halt. <b>Why Deequ over GX here:</b> single-pass metric computation is the deciding factor at 5B rows — the per-scan cost of many independent checks is what kills you.",
    stack: ["Spark", "PyDeequ", "Delta Lake", "Airflow"]
  },
  {
    topic: "dataquality",
    level: "intermediate",
    title: "GE vs. Soda vs. dbt tests: which tool?",
    problem: "Three teams need DQ: (a) analytics engineers who live entirely in dbt on Snowflake, (b) a platform team that wants concise warehouse checks with built-in freshness/anomaly and minimal Python, (c) a Python ML team validating Pandas and Spark DataFrames mid-pipeline. Assign a tool to each and justify.",
    solution: "<ul><li>(a) <b>dbt tests</b> — assertions co-located with models, gate via <code>dbt build</code>; zero new tooling for a dbt-native team (add <code>dbt-expectations</code> for richer checks).</li><li>(b) <b>Soda Core</b> — concise SodaCL YAML, warehouse-native, built-in <code>freshness</code>/anomaly checks, fast to adopt with little Python.</li><li>(c) <b>Great Expectations</b> (or Pandera) — Python-first, same Suites across Pandas dev and Spark prod, returns rich pass/fail metrics in-code.</li></ul> <b>Gotcha:</b> there's no single 'best' tool — match it to <i>where the team already works</i>. Forcing GX on a pure-dbt team, or dbt tests on a mid-pipeline Pandas DataFrame, creates friction that gets the checks skipped.",
    stack: ["dbt", "Soda", "Great Expectations", "Snowflake", "Spark"]
  },
  {
    topic: "dataquality",
    level: "intermediate",
    title: "Static threshold vs. anomaly detection for volume",
    problem: "Your <code>orders</code> volume monitor is <code>row_count &gt; 1000</code>. It never fires on weekends (real volume is ~5000 weekday, ~1200 weekend) and missed a Black-Friday day that came in at 40% of expected because 40% still cleared 1000. How do you fix the monitor?",
    solution: "A static floor can't model <b>seasonality</b> — weekday/weekend and holiday patterns make one fixed number both too loose and too tight. Switch to <b>anomaly detection</b>: learn the historical distribution and flag deviations relative to <i>normal for this table and this day-of-week</i>. Roll-your-own with a z-score (<code>ABS(rows - mu) &gt; 3*sd</code> over a trailing window partitioned by day-type), or use Soda/Elementary/Monte Carlo's learned baselines. <b>Gotcha:</b> the Black-Friday miss shows the failure mode — a threshold that only catches 'near zero' is blind to a large-but-not-empty drop; a percentage-of-expected band catches it.",
    stack: ["Soda", "Snowflake", "Elementary"]
  },
  {
    topic: "dataquality",
    level: "intermediate",
    title: "One framework across Pandas, Spark, and Snowflake",
    problem: "You have DQ needs in three places: Pandas in local dev, Spark for the heavy prod jobs, and a Snowflake warehouse for the marts. Stakeholders want a <i>consistent</i> definition of 'correct' across all three without maintaining three rulebooks. What's the play?",
    solution: "<b>Great Expectations</b> covers all three with the <b>same Suites</b> stored in git (Pandas Datasource in dev, Spark Datasource for big jobs, SQL Datasource for Snowflake), so 'correct' is defined once and runs everywhere. Then layer <b>Soda or dbt tests + Elementary</b> on Snowflake for warehouse-native checks with less code, and reach for <b>Deequ/PyDeequ</b> where a Spark job needs single-pass metrics on billions of rows. <b>Why GX as the backbone:</b> its multi-backend support is the thing no other single tool gives you; you supplement it where a specialized tool is cheaper, not replace it per-environment.",
    stack: ["Great Expectations", "Spark", "Snowflake", "dbt", "Elementary"]
  },
  {
    topic: "dataquality",
    level: "intermediate",
    title: "Validating a Kafka stream",
    problem: "A Kafka topic feeds a real-time consumer. There's no nightly batch to gate — data flows continuously. You need schema safety plus value/volume/freshness checks, but you can't 'halt the pipeline' the way a batch DAG does. What's the pattern?",
    solution: "Split by check type. <b>Schema at the boundary:</b> a Confluent schema registry (Avro/Protobuf) rejects malformed events on produce; poison messages go to a <b>dead-letter queue</b> — this replaces the hard circuit breaker for structure. <b>Value/volume/freshness:</b> validate <b>micro-batches</b> in the consumer (Spark Structured Streaming + GX/Deequ), or check the <i>landed</i> table on a schedule with Soda/GX. <b>Gotcha:</b> in streaming you can't stop the world for one bad record — <b>quarantine + alert</b> is the default, and you monitor the landing table for the aggregate anomalies (freshness lag, volume drop) that per-message checks can't see.",
    stack: ["Kafka", "Schema Registry", "Spark", "Great Expectations", "Soda"]
  },
  {
    topic: "dataquality",
    level: "intermediate",
    title: "Warning vs. blocking Suites to kill alert fatigue",
    problem: "A GX Checkpoint flags thousands of rows nightly and blocks the pipeline, but some 'failures' are legitimate edge cases (a valid rare country code, a genuinely large order). The on-call team is drowning and starting to ignore the gate. What do you change?",
    solution: "Don't blanket-disable the gate — <b>tier severity</b>. Keep <b>hard-blocking</b> Expectations only for integrity-critical rules (null PK, schema break, broken FK) in an error Suite that <code>raise</code>s. Move noisy edge-case checks to a <b>warning</b> Suite that alerts but doesn't halt, and <b>quarantine</b> failing rows to a side table while clean rows proceed. Then fix genuine issues at source, set realistic thresholds (<code>mostly=0.99</code>), and add a data contract so edge cases stop arriving. <b>Gotcha:</b> the real bug is treating all failures as equal — a gate that cries wolf gets ignored, which is worse than no gate.",
    stack: ["Great Expectations", "Airflow", "Snowflake"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "dataquality",
    level: "advanced",
    title: "End-to-end observability with data contracts at scale",
    problem: "A platform team owns 300+ tables across dozens of producers. Incidents are frequent, root-causing one takes hours, and a single upstream break fires 40 downstream alarms. Explicit per-table tests can't scale to cover unknown-unknowns across all of it. Design the DQ strategy.",
    solution: "Shift left <b>and</b> add breadth. <b>Data contracts</b> at each producer boundary — schema + freshness/volume SLAs enforced in CI and at publish (schema registry / dbt contracts) — so breakage is caught before production. Deploy an <b>observability platform</b> (Monte Carlo or Soda) across the warehouse for the five pillars: automatic freshness, volume, schema-change, and quality anomaly detection, plus <b>lineage</b> to compute blast radius and pinpoint the upstream culprit. Route alerts <b>by asset ownership</b>; use severity tiers and <b>lineage-based grouping</b> so one upstream break collapses into a single alert instead of 40. <b>Why not just more tests:</b> at 300 tables you can't hand-write every rule — learned baselines cover the unknowns, contracts prevent the knowns.",
    stack: ["dbt contracts", "Schema Registry", "Monte Carlo", "Snowflake", "Airflow"]
  },
  {
    topic: "dataquality",
    level: "advanced",
    title: "Debugging: dashboard 'looks off' but every check is green",
    problem: "Finance says a KPI dropped 15% but every DQ test passes, the dbt build is green, freshness is fine, and volume is within band. The number is genuinely wrong. Where do you look, and what class of bug evades all your existing checks?",
    solution: "This is a <b>semantic/consistency</b> bug that row-level and aggregate-shape checks miss. Likely culprits: a <b>silent schema evolution</b> (a producer renamed/re-typed a column and the join now drops rows), a <b>duplicated partition</b> or <b>double-load</b> that inflates a denominator, a timezone/currency shift, or a late-arriving dimension causing fan-out in a JOIN. Use <b>lineage</b> to walk upstream from the KPI and <b>reconciliation</b> checks (does the mart total tie back to the source total?) — the thing you're missing is a <b>cross-table consistency</b> assertion, not another null/range check. <b>Gotcha:</b> 'all green' with a wrong number almost always means the checks validate <i>each table in isolation</i> but nothing validates that the tables <i>agree with each other</i>.",
    stack: ["dbt", "Monte Carlo", "Snowflake", "Great Expectations"]
  },
  {
    topic: "dataquality",
    level: "advanced",
    title: "Performant incremental validation on a huge partitioned table",
    problem: "A 10TB Snowflake fact table grows by one daily partition. A naive GX/Soda run scans the whole table every night — 25 minutes and rising, and it's blocking the pipeline. But you still need some whole-table invariants (global uniqueness of a business key). Reconcile speed with correctness.",
    solution: "Validate the <b>new partition incrementally</b> as the blocking gate — most checks (nulls, ranges, enum validity, row count) only need today's slice, and pushing them to warehouse SQL keeps compute next to the data. For genuinely <b>global</b> invariants like cross-partition key uniqueness, don't full-scan nightly: maintain a running count/hash or check uniqueness <i>within</i> the new partition plus a <b>MERGE that rejects/flags collisions on load</b>, and schedule the expensive full-table reconciliation <b>off the critical path</b> (weekly, non-blocking). <b>Gotcha:</b> the trap is either full-scanning every night (slow) or checking only the partition and silently allowing a cross-day duplicate key — you need the load-time collision check to cover the gap.",
    stack: ["Snowflake", "Soda", "Great Expectations", "Airflow"]
  },
  {
    topic: "dataquality",
    level: "advanced",
    title: "Schema evolution vs. schema enforcement",
    problem: "A producer needs to add a nullable column and later widen an <code>int</code> to <code>bigint</code>. Your Delta ingest has schema enforcement on, so their deploy breaks your pipeline; but if you turn enforcement off, the last incident (a silently dropped column) recurs. How do you allow evolution without losing enforcement?",
    solution: "Enforcement and evolution aren't opposites — you allow <b>controlled, additive</b> evolution while rejecting <b>breaking</b> changes. Classify changes: <b>backward-compatible</b> (add nullable column, widen a type) are safe and can use Delta <code>mergeSchema</code> / schema-registry backward-compat rules; <b>breaking</b> (drop column, narrow type, rename) must be rejected and negotiated via the <b>data contract</b> and a versioned schema. Gate schema changes in <b>CI</b> against the registry's compatibility mode so a bad change fails the producer's PR, not your 2 a.m. pipeline. <b>Gotcha:</b> blanket <code>mergeSchema=true</code> re-introduces the silent-drop problem — the fix is compatibility <i>rules</i>, not an on/off switch.",
    stack: ["Delta Lake", "Schema Registry", "Spark", "dbt contracts"]
  },
  {
    topic: "dataquality",
    level: "advanced",
    title: "Backfill poisons the anomaly baseline",
    problem: "You backfill 90 days of corrected history into a table. The next night your volume and freshness anomaly monitors go haywire — the backfill spiked row counts and the corrected values shifted the distribution, so learned baselines now flag every subsequent day as anomalous. How do you prevent and recover from this?",
    solution: "Backfills and reprocessing are <b>legitimate operations</b> that learned baselines misread as incidents. <b>Prevent:</b> suppress/mute monitors during a known backfill window (maintenance mode), tag the backfilled runs so the platform excludes them from baseline training, and gate the backfill through the same validity checks so the corrected data is trustworthy. <b>Recover:</b> re-train/re-seed the baseline from a clean window <i>after</i> the backfill, or exclude the spike days from the trailing stats. <b>Gotcha:</b> the deeper lesson — anomaly detection assumes 'the past is normal'; any bulk operation that rewrites the past will generate false positives unless the platform is told it was intentional. This is why maintenance-window suppression is a core anti-fatigue control.",
    stack: ["Monte Carlo", "Spark", "Snowflake", "Airflow"]
  },
  {
    topic: "dataquality",
    level: "advanced",
    title: "Contract enforcement point: producer CI vs. consumer ingest",
    problem: "Your team keeps getting broken by an upstream producer. You could (a) validate their data defensively at <b>your</b> ingest and quarantine/reject, or (b) push a <b>contract test in the producer's CI</b> that fails their PR before they ship. Both 'work.' Argue which is right and when you'd still do both.",
    solution: "Prefer <b>(b) shift-left to producer CI</b>: catching a breaking change in the producer's PR is orders of magnitude cheaper than every consumer discovering it in production, and it makes the producer <b>own</b> the interface rather than externalizing cleanup onto N downstream teams. But (a) is still necessary as <b>defense-in-depth</b> — you don't control the producer's discipline, and runtime data can violate a contract that compiled fine (bad values, volume drops the CI test can't see). <b>The right answer is layered:</b> contract + CI check at the source to prevent structural breakage, plus a <b>trust-but-verify</b> ingest gate (quarantine on violation) at the boundary for the runtime failures CI can't catch. <b>Gotcha:</b> relying only on your own ingest cleanup is the classic anti-pattern — it scales O(consumers) instead of O(1) and leaves the root cause unfixed.",
    stack: ["Schema Registry", "dbt contracts", "Great Expectations", "Kafka", "Airflow"]
  }
);
