window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "dbt",
    level: "beginner",
    title: "Choosing a materialization for a staging model",
    problem: "You're building <code>stg_orders</code>: a thin 1:1 model over the raw <code>orders</code> table that just renames columns and casts types. It's referenced by three downstream marts. A teammate set it to <code>materialized='table'</code> \"to make it fast.\" Raw orders is 40M rows and lands hourly. Is <code>table</code> the right call, and what should staging models generally be?",
    solution: "Keep staging as a <b>view</b>. Staging does only lightweight rename/cast, so there's no heavy computation to cache — a view adds <b>zero storage</b>, is <b>always fresh</b> (no rebuild lag after the hourly load), and costs nothing until queried. Making it a <code>table</code> forces a full 40M-row rebuild every run and can serve stale data between runs.<br>Rule of thumb: <b>staging = views</b>, <b>marts queried often = tables</b>, <b>big append-only facts = incremental</b>. Only promote a view to a table when it's expensive to compute <i>and</i> queried repeatedly.",
    stack: ["dbt", "Snowflake"]
  },
  {
    topic: "dbt",
    level: "beginner",
    title: "ref() vs hardcoded table names",
    problem: "A model contains <code>from analytics.stg_customers</code> (a hardcoded, fully-qualified table name) instead of <code>{{ ref('stg_customers') }}</code>. It runs fine in production. In the pull-request dev environment it either fails or silently reads production data. Why, and what's the fix?",
    solution: "Hardcoding the name breaks dbt's two guarantees. First, dbt infers the DAG from <code>ref()</code> edges — a hardcoded name records <b>no dependency</b>, so dbt may build this model <i>before</i> its upstream, and selectors like <code>stg_customers+</code> won't include it. Second, <code>ref()</code> resolves to the <b>environment-aware</b> relation (your dev schema in CI, prod in prod); the hardcoded <code>analytics.*</code> always points at prod, so dev tests silently validate against prod data.<br>Fix: always use <code>{{ ref('stg_customers') }}</code> for models and <code>{{ source(...) }}</code> for raw tables.",
    stack: ["dbt"]
  },
  {
    topic: "dbt",
    level: "beginner",
    title: "Picking the right generic test",
    problem: "Your <code>fct_orders</code> has an <code>order_id</code> (should be one row per order), a <code>customer_id</code> that must exist in <code>stg_customers</code>, and a <code>status</code> that can only be <code>placed</code>, <code>shipped</code>, or <code>completed</code>. Which built-in generic tests do you attach to each column, and what does each actually guarantee?",
    solution: "Attach: <code>order_id</code> → <b>unique</b> + <b>not_null</b> (grain integrity — no dupes, no missing keys). <code>customer_id</code> → <b>relationships</b> to <code>ref('stg_customers')</code> field <code>customer_id</code> (referential integrity — every order points at a real customer, catching orphaned/late-arriving dimension rows). <code>status</code> → <b>accepted_values</b> with the three allowed values (catches a new unexpected status from the source before it silently reaches a dashboard).<br>These run in <code>dbt build</code> in DAG order and halt downstream models on failure, so bad data doesn't propagate.",
    stack: ["dbt"]
  },
  {
    topic: "dbt",
    level: "beginner",
    title: "Seed vs source for a lookup table",
    problem: "You need a <code>country_code → region</code> mapping (about 250 rows, changes maybe twice a year) and a <code>raw_orders</code> table (40M rows, loaded hourly by Fivetran). One teammate wants both as seeds; another wants both as sources. Which belongs where, and why does it matter?",
    solution: "The mapping is a <b>seed</b>: a small, static, version-controlled CSV in <code>seeds/</code> loaded by <code>dbt seed</code> — perfect for lookup data that lives with your code and changes rarely, and it becomes reviewable in git. <code>raw_orders</code> is a <b>source</b>: dbt does <i>not</i> load it (Fivetran does); you just <i>declare</i> it in YAML so you get lineage, docs, and freshness checks.<br>Never seed large or frequently-changing data — CSVs in git balloon the repo and seeds have no incremental logic. Never treat externally-loaded tables as seeds — dbt would try to overwrite them.",
    stack: ["dbt", "Fivetran"]
  },
  {
    topic: "dbt",
    level: "beginner",
    title: "Why dbt build over dbt run",
    problem: "A team's production job runs <code>dbt run</code> then, separately and only nightly, <code>dbt test</code>. A source started emitting duplicate <code>order_id</code>s at 09:00; the duplicates flowed into <code>fct_orders</code> and into a revenue dashboard all day. Tests caught it at midnight. How should the job be structured to prevent this?",
    solution: "Use <b><code>dbt build</code></b>, not <code>run</code>-then-<code>test</code>. <code>build</code> interleaves models, tests, seeds, and snapshots in <b>DAG order</b>: it tests each model right after building it and <b>halts every downstream model</b> when an upstream test fails. Had the <code>unique</code> test on <code>order_id</code> run immediately after <code>stg_orders</code>, <code>fct_orders</code> and the dashboard table would never have been built on top of corrupt data.<br>Running tests hours later means bad data is already published; <code>build</code> makes tests a <b>gate</b>, not an afterthought.",
    stack: ["dbt"]
  },
  {
    topic: "dbt",
    level: "beginner",
    title: "DRY logic with a macro",
    problem: "Twelve models each repeat the same expression to convert cents to dollars: <code>round(amount_cents / 100.0, 2)</code>. Finance decides amounts should now round to 4 decimals for one currency. You'd have to edit twelve files and risk missing one. How does dbt let you fix this in one place?",
    solution: "Extract the logic into a <b>macro</b> — a reusable Jinja function — and call it everywhere: <code>{{ cents_to_dollars('amount_cents', scale=2) }}</code>. Now the conversion lives in <b>one file</b>; changing the default scale or per-call scale updates all consumers on the next run, and there's a single place to test and document it.<br>Macros are dbt's DRY mechanism for SQL (the same idea behind built-ins like <code>ref</code>/<code>source</code>). The gotcha: don't over-abstract trivial one-liners into macros that hurt readability — reach for a macro when logic is <i>repeated</i> and likely to <i>change together</i>.",
    stack: ["dbt"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "dbt",
    level: "intermediate",
    title: "merge vs insert_overwrite for a large fact",
    problem: "<code>fct_events</code> is incremental, 3B rows, partitioned by <code>event_date</code> on BigQuery. Late-arriving events can update a partition up to 3 days old. Your current model uses the <code>merge</code> strategy on <code>unique_key='event_id'</code>, and each run scans huge amounts of data and costs keep climbing. What strategy do you switch to and how do you bound the cost?",
    solution: "Switch to <b><code>insert_overwrite</code></b> and rebuild only the last 3 days of <b>partitions</b> each run. <code>merge</code> on BigQuery must join new rows against the <i>entire</i> target to find matches — expensive on 3B rows and it scans far more than the delta. <code>insert_overwrite</code> replaces whole partitions atomically: your <code>is_incremental()</code> filter selects <code>event_date >= current_date - 3</code>, dbt recomputes just those partitions and swaps them in.<br>Set <code>partition_by</code> and use a dynamic partition list so only touched partitions are replaced. Gotcha: <code>insert_overwrite</code> is idempotent per partition but replaces the <i>whole</i> partition, so your SELECT must reproduce <b>all</b> rows for each date it touches, not just the new ones.",
    stack: ["dbt", "BigQuery", "Airflow"]
  },
  {
    topic: "dbt",
    level: "intermediate",
    title: "Wiring dbt into an Airflow ELT pipeline",
    problem: "Fivetran lands raw tables in Snowflake. You must orchestrate freshness checks, transformations, and a BI refresh in Airflow. A colleague proposes a single <code>BashOperator</code> running <code>dbt build</code>. When one model fails at 02:00 they have to rerun the entire project. Design a better integration and justify it.",
    solution: "Run <code>dbt source freshness</code> first (fail fast if ingestion is broken), then execute dbt via the <b>Cosmos</b> library's <code>DbtTaskGroup</code>, which renders dbt's DAG as <b>individual Airflow tasks</b> — so a failed model retries in isolation and you can restart from the failure point, not the whole run. Finish with a BI-refresh task gated on success.<br>A single <code>BashOperator</code> is opaque: no per-model retries, no granular lineage in the Airflow UI, all-or-nothing reruns. Cosmos gives observability and precise recovery. Keep Airflow as the <i>scheduler/dependency manager</i> and let dbt own <i>transformation ordering</i> — don't duplicate the DAG by hand.",
    stack: ["Fivetran", "Snowflake", "dbt", "Airflow (Cosmos)"]
  },
  {
    topic: "dbt",
    level: "intermediate",
    title: "Standing up Slim CI on pull requests",
    problem: "Full-project CI takes 45 minutes and rebuilds 400 models on every PR, even when someone changes one staging model's comment. Warehouse cost for CI is now material. How do you make CI build only what changed, and what does the setup require?",
    solution: "Use <b>Slim CI</b>: <code>dbt build --select state:modified+ --defer --state ./prod-manifest</code>. dbt diffs the PR against a <b>stored production <code>manifest.json</code></b> (downloaded as an artifact), builds only <b>modified models plus their descendants</b> (<code>+</code>), and <b>defers</b> unchanged <code>ref()</code>s to existing prod objects instead of rebuilding them.<br>Requirements: a persisted prod manifest (from the last successful prod run) and a CI schema. Result: a one-line comment change builds ~0 models; a staging change builds just its subtree. Gotcha: keep the state manifest fresh — a stale manifest misclassifies what changed and can under-build.",
    stack: ["dbt", "GitHub Actions", "Snowflake"]
  },
  {
    topic: "dbt",
    level: "intermediate",
    title: "Snapshot strategy: timestamp vs check",
    problem: "You must track history (SCD2) of a <code>products</code> table. Its <code>updated_at</code> column exists but the source team admits it's <i>sometimes</i> not bumped on price-only edits. You care specifically about price and status changes. Which snapshot strategy do you choose, and what's the tradeoff?",
    solution: "Use the <b><code>check</code> strategy</b> on the specific columns you care about (<code>check_cols=['price','status']</code>). The <b><code>timestamp</code></b> strategy trusts <code>updated_at</code> to move on every change — but since it's unreliable here, real price edits would be <b>missed</b> and history would be wrong. <code>check</code> compares the actual column values each run and records a new version whenever they differ, independent of any timestamp.<br>Tradeoff: <code>check</code> is more robust but more expensive (it compares column values across the whole table each run) and only detects changes on the listed columns; <code>timestamp</code> is cheaper and captures <i>all</i> changes but is only as trustworthy as the source's <code>updated_at</code>. Run <code>dbt snapshot</code> <b>before</b> <code>dbt build</code> so downstream models see current history.",
    stack: ["dbt", "Snowflake"]
  },
  {
    topic: "dbt",
    level: "intermediate",
    title: "Data contracts on a public-facing model",
    problem: "<code>dim_customers</code> feeds a downstream ML feature pipeline and a partner-facing API. Twice this quarter someone renamed a column or changed a type in dbt and silently broke consumers. You want the build itself to fail when the model's shape changes incompatibly. What dbt feature do you use and how?",
    solution: "Enforce a <b>data contract</b> on the model: set <code>contract: {enforced: true}</code> in the model's YAML and declare every column's <b>name and data type</b>. dbt then validates the compiled SQL's output against the declared schema <b>at build time</b> — a renamed column, a dropped column, or a type change <b>fails the run</b> before it reaches consumers, rather than breaking them silently downstream.<br>Pair it with <b>model versions</b> (<code>v1</code>/<code>v2</code>) and <code>deprecation_date</code> so you can evolve the schema without a breaking change: publish <code>dim_customers_v2</code>, migrate consumers, then retire <code>v1</code>. Contracts turn implicit assumptions into an enforced, reviewable API.",
    stack: ["dbt", "BigQuery"]
  },
  {
    topic: "dbt",
    level: "intermediate",
    title: "Layering: where does a reused join belong?",
    problem: "Three marts (<code>fct_revenue</code>, <code>dim_customers</code>, <code>fct_ltv</code>) each independently re-join orders to payments to compute a paid-order flag — the same 30 lines of SQL copy-pasted three times. One dev suggests making it a <code>table</code> everyone selects from; another says a macro. What's the idiomatic dbt layering solution?",
    solution: "Put the shared join in an <b>intermediate model</b> (<code>int_orders_joined_payments</code>), materialized <b>ephemeral</b>. It sits between staging and marts, encapsulates the reusable business logic once, and — being ephemeral — is <b>inlined as a CTE</b> into each consumer, so it adds no table to the warehouse while keeping the three marts DRY and the lineage readable.<br>A shared <code>table</code> works too but adds storage and a rebuild step, sensible only if the join is expensive and queried directly. A macro is wrong here: this is <i>data logic</i> (a join producing rows), not a reusable <i>SQL snippet</i>. Rule: repeated <b>row-producing logic</b> → intermediate model; repeated <b>expression/snippet</b> → macro.",
    stack: ["dbt"]
  },
  {
    topic: "dbt",
    level: "intermediate",
    title: "Great Expectations vs dbt tests — draw the line",
    problem: "Your team already runs dbt generic tests (unique, not_null, relationships). Stakeholders now want richer checks: column value distributions, row-count deltas vs yesterday, and a KS-test that a numeric column's distribution hasn't drifted. Do you push everything into dbt, or bring in Great Expectations, and where does each run?",
    solution: "Split by <b>what each is good at</b>. Keep <b>schema/relational integrity</b> in dbt — unique/not_null/relationships/accepted_values plus <code>dbt-expectations</code> for common value/range checks — because they run <b>in the build DAG</b> and gate downstream models. Use <b>Great Expectations</b> for <b>statistical/distributional</b> validation (distribution drift, KS-tests, cross-dataset profiling, richer data-quality reporting) that dbt's SQL-assertion model handles awkwardly.<br>Orchestrate both in Airflow: <code>dbt build</code> (structural gate) → GE checkpoint (statistical gate) → publish. Don't duplicate the same check in both tools; put each assertion where it's cheapest to express and where its failure should stop the pipeline.",
    stack: ["dbt", "Great Expectations", "Airflow"]
  },
  {
    topic: "dbt",
    level: "intermediate",
    title: "Exposures and freshness to catch a late source",
    problem: "An executive dashboard showed yesterday's stale numbers because an upstream ingestion job ran late, yet <code>dbt build</code> reported success (it just modeled old data). Leadership asks: how do we (a) catch staleness before models run and (b) know which dashboards depend on which sources?",
    solution: "For (a): declare <b>source freshness</b> — a <code>loaded_at_field</code> plus <code>warn_after</code>/<code>error_after</code> thresholds — and run <code>dbt source freshness</code> <b>before</b> <code>dbt build</code> in the schedule, so a stale source <b>errors and blocks the run</b> instead of quietly modeling old data. For (b): declare the dashboard as an <b>exposure</b> in YAML pointing at its upstream models, so <code>dbt docs</code> lineage extends into BI and <code>+exposure:exec_dashboard</code> selects everything it depends on.<br>Together: freshness turns silent staleness into a loud failure, and exposures make the blast radius of any late/broken source visible before you're paged by an executive.",
    stack: ["dbt", "Airflow", "Looker"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "dbt",
    level: "advanced",
    title: "Incremental model quietly dropping rows",
    problem: "An incremental <code>fct_events</code> (merge on <code>event_id</code>, filter <code>where event_ts > (select max(event_ts) from {{ this }})</code>) passes all tests, but Finance notices ~0.5% of events are missing from recent days. Full-refresh makes them reappear. Late-arriving events from a mobile SDK can be delayed by hours. Diagnose the root cause and fix it.",
    solution: "The bug is the <b>watermark filter</b>: <code>event_ts > max(event_ts)</code> uses <b>event time</b>, but late events arrive with an <code>event_ts</code> <i>older</i> than the current max, so they fall below the watermark and are <b>never picked up</b> — silently dropped. Full-refresh reprocesses everything, which is why they reappear.<br>Fixes: (1) filter on a <b>lookback window</b> — <code>event_ts >= (select max(event_ts) from {{ this }}) - interval '24 hours'</code> — reprocessing a safe overlap; the <code>merge</code> on <code>event_id</code> makes re-ingesting overlap idempotent. Or (2) partition by event_date and use <code>insert_overwrite</code> on a trailing N-day window. Or (3) use the <b>microbatch</b> strategy, which manages time-window batches and reliable backfills for exactly this pattern. Prefer a lookback/microbatch over ingestion-time filtering when late data is real.",
    stack: ["dbt", "Snowflake", "Airflow"]
  },
  {
    topic: "dbt",
    level: "advanced",
    title: "Governing one metric definition across BI tools",
    problem: "MRR is 3% higher in Tableau than in the internal Looker dashboard, and both differ from the CFO's spreadsheet. Each was built by re-implementing the MRR SQL. Leadership no longer trusts any dashboard. You have clean <code>fct_subscriptions</code>. How do you make every consumer agree, and what's the failure mode to avoid?",
    solution: "The divergence is three <b>independent re-implementations</b> of MRR — different filters, proration, and churn handling. Move the definition <b>up</b> into the dbt <b>Semantic Layer / MetricFlow</b>: define a semantic model over <code>fct_subscriptions</code> and one <code>mrr</code> metric with explicit measures/dimensions. Tableau, Looker, and the metadata API then all query the <b>Semantic Layer</b>, generating identical SQL — the numbers reconcile <i>by construction</i>.<br>Add CI unit tests on the underlying model so proration logic is pinned. Failure mode to avoid: teams <i>bypassing</i> the layer and hand-writing SQL again — enforce access through the SL API and treat any local MRR calculation as a governance violation. One governed definition beats three \"correct\" ones.",
    stack: ["dbt Cloud", "Semantic Layer/MetricFlow", "Snowflake", "Tableau", "Looker"]
  },
  {
    topic: "dbt",
    level: "advanced",
    title: "Streaming ingest + batch modeling on the lakehouse",
    problem: "Clickstream arrives continuously via Kafka at ~50k events/sec. Analysts need modeled, tested, sessionized tables but must not write or operate streaming SQL. You must also make backfills of a bad day cheap and idempotent. Design the boundary between streaming and dbt, and justify the materialization.",
    solution: "Separate concerns: <b>Spark Structured Streaming</b> consumes Kafka and writes <b>append-only Delta bronze</b> tables (handles the streaming, exactly-once, schema evolution). <b>dbt (dbt-databricks)</b> owns silver/gold as <i>batch</i>: an <b>incremental</b> <code>fct_clickstream</code> with <code>insert_overwrite</code> on the <code>event_date</code> partition, so re-running a bad day <b>atomically replaces</b> that partition — idempotent, cheap backfill, no dupes. <code>dim_</code> marts join reference data; <b>unit tests</b> pin the sessionization logic against mocked inputs.<br>Why this boundary: dbt has no streaming engine and shouldn't emulate one; Spark shouldn't own analytics modeling. dbt runs on a Databricks Job after the stream lands data. Gotcha: with <code>insert_overwrite</code> the SELECT must reproduce the <b>full</b> partition, and watch for events straddling the partition boundary at midnight.",
    stack: ["Kafka", "Spark Structured Streaming", "Delta Lake", "Databricks", "dbt"]
  },
  {
    topic: "dbt",
    level: "advanced",
    title: "Schema drift breaking an incremental merge",
    problem: "The upstream app team added a <code>device_type</code> column to the events source. Overnight, the incremental <code>fct_events</code> either errored on the merge or (worse, on another warehouse) started writing NULLs and dropped the column entirely on new rows. Explain what happened and how to make incrementals resilient to additive schema changes.",
    solution: "By default an incremental model's target schema is <b>fixed at first build</b>; when new source columns appear, the <code>merge</code>/insert can mismatch columns and error, or silently ignore the new column — depending on adapter. The control is <b><code>on_schema_change</code></b>: set <code>append_new_columns</code> to add the new <code>device_type</code> to the target and backfill NULLs for history, or <code>sync_all_columns</code> to add <i>and</i> remove to match, or <code>fail</code> to make drift a loud, deliberate decision.<br>Note this handles <b>additive</b> drift only. A <i>type change</i> or renamed column still requires <code>--full-refresh</code>. Best practice: set <code>on_schema_change: append_new_columns</code> plus a <b>contract</b> or a source <code>freshness</code>/schema test so drift is detected and handled, not discovered via NULLs in a dashboard.",
    stack: ["dbt", "Snowflake", "BigQuery"]
  },
  {
    topic: "dbt",
    level: "advanced",
    title: "Point-in-time correctness with a range join",
    problem: "The CRM overwrites a customer's <code>segment</code> in place. Finance needs revenue attributed to the segment <i>as it was at order time</i>, not today's segment. Orders are 200M rows; the naive fix — snapshot the CRM then join on <code>customer_id</code> — inflates revenue and produces duplicate order rows. What's wrong and how do you build it correctly and efficiently?",
    solution: "Snapshotting gives you SCD2 rows (<code>dbt_valid_from</code>/<code>dbt_valid_to</code>) — <b>multiple versions per customer</b>. Joining on <code>customer_id</code> alone <b>fans out</b> each order to every historical segment version → duplicates and inflated revenue. The correct join is a <b>range (as-of) join</b>: match each order to the single snapshot row where <code>order_date >= dbt_valid_from AND order_date < coalesce(dbt_valid_to, '9999-12-31')</code>, attributing revenue to the historically-correct segment.<br>At 200M rows, guard performance: cluster/partition the snapshot on <code>customer_id</code> + validity, and consider warehouses with native <code>ASOF JOIN</code> (Snowflake/Databricks) to avoid an expensive inequality join. Run <code>dbt snapshot</code> <b>before</b> <code>dbt build</code> daily so today's changes are captured before modeling. This reconstructs point-in-time truth the mutable source can't provide.",
    stack: ["dbt (snapshots)", "Snowflake", "Airflow"]
  },
  {
    topic: "dbt",
    level: "advanced",
    title: "Nightly build blows past its SLA — find the bottleneck",
    problem: "The prod <code>dbt build</code> must finish by 06:00 but now runs 4+ hours and misses the SLA. It's a 900-model project on Snowflake, run with <code>--threads 4</code>. Two huge <code>table</code> marts full-rebuild nightly; a wide fan-out staging layer has one model everything waits on. You can't just \"throw compute\" without cost review. Diagnose and give a prioritized fix.",
    solution: "Attack it methodically. <b>(1) Profile</b>: parse <code>run_results.json</code> for per-model execution time to find the true long-pole, and inspect the DAG for a <b>serialization bottleneck</b> — if one model gates a wide fan-out, no thread count helps until it's split or made ephemeral. <b>(2) Parallelism</b>: raise <code>--threads</code> (e.g. 4→12) if the DAG has independent branches and the Snowflake warehouse can absorb the concurrency — cheaper than a bigger warehouse. <b>(3) Materialization</b>: convert the two full-rebuild <code>table</code> marts to <b>incremental</b> so nightly cost scales with the delta, not the full history — usually the biggest single win. <b>(4) Warehouse sizing</b>: route the heavy marts to a larger warehouse only for their step (multi-warehouse config), keeping small models on a cheap one.<br>Sequence by ROI: incrementalize the giants first, unblock the fan-out, then tune threads/warehouse. Measure after each change — don't guess. The trap is scaling compute before removing the DAG bottleneck, which just burns money at the same wall-clock.",
    stack: ["dbt", "Snowflake", "Airflow"]
  }
);
