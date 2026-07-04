window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ───────────────────────── BEGINNER (6) ─────────────────────────
  {
    topic: "datamodeling",
    level: "beginner",
    title: "Declare the grain for a retail sales fact",
    problem: "A sales report needs revenue by product, by store, and by day, but also line-level discount detail on receipts. The team debates whether the fact table should have one row per receipt or one row per receipt line item. Sales_amount and discount_amount are the measures. What grain do you pick and why?",
    solution: "Declare the grain as <b>one row per receipt line item</b> — the most <b>atomic</b> grain available. You can always aggregate line items up to receipt, day, store, or product totals, but you can never split a receipt-level row back down to per-product detail. Line-item grain also lets every measure (extended_price, quantity, discount) be true at that grain, avoiding double-counting. Carry <code>receipt_number</code> as a <b>degenerate dimension</b> in the fact so you can still group lines back into their receipt.",
    stack: ["Kimball", "SQL"]
  },
  {
    topic: "datamodeling",
    level: "beginner",
    title: "Pick the SCD type for a corrected typo",
    problem: "A data steward finds that dim_product has 'Cofee Mug' instead of 'Coffee Mug' — a pure data-entry typo. No report should ever want to see the misspelled version, and there is no analytical meaning to the 'change.' Which SCD type applies?",
    solution: "Use <b>SCD Type 1 (overwrite)</b>. The old value has no business meaning worth preserving — nobody wants 'as-was' reporting on a typo. Type 1 simply updates the attribute in place, keeping the dimension clean with no extra rows or columns. Reserve <b>Type 2</b> for changes that carry real history (a customer moving city, a product being recategorized) where past facts must stay attributed to the old value. Applying Type 2 to typos would clutter the dimension with meaningless versions.",
    stack: ["Kimball"]
  },
  {
    topic: "datamodeling",
    level: "beginner",
    title: "Surrogate key vs natural key for dim_customer",
    problem: "The source Postgres customers table has a stable <code>customer_id</code> primary key. A junior engineer proposes reusing <code>customer_id</code> directly as the dimension PK and the fact FK to save a step. You need SCD Type 2 history on this dimension. Why is that a problem?",
    solution: "Type 2 requires <b>multiple rows per customer</b> — one per version — so the natural <code>customer_id</code> would repeat and cannot serve as a unique PK. Introduce a warehouse-generated <b>surrogate key</b> (integer identity/sequence, or a dbt hash) as the dimension PK and the fact FK; keep <code>customer_id</code> as a regular attribute for lineage. Surrogates also decouple you from source key reuse/changes, join faster than strings, and let you reserve a <code>-1</code> 'Unknown' row for missing/late dimensions. Natural keys as the PK break the moment history matters.",
    stack: ["Kimball", "SQL"]
  },
  {
    topic: "datamodeling",
    level: "beginner",
    title: "Classify a daily account-balance fact",
    problem: "A banking team stores one row per account per day holding that day's closing balance. An analyst tries to compute 'total balance for the month' by SUMming the balance column across all days and gets a wildly inflated number. What kind of fact is this and what went wrong?",
    solution: "This is a <b>periodic snapshot</b> fact (one row per entity per fixed period). The balance is a <b>semi-additive</b> measure: you can sum it across accounts, but <b>not across time</b> — adding 30 daily balances counts the same money 30 times. Correct aggregations over time use the <b>last</b> (or average) balance in the period, not SUM. Only fully additive measures (like transaction amounts in a transaction fact) can be summed across every dimension including time.",
    stack: ["Kimball", "SQL"]
  },
  {
    topic: "datamodeling",
    level: "beginner",
    title: "Star vs snowflake for a product dimension",
    problem: "dim_product currently repeats category_name and department_name text on every product row. A modeler wants to normalize these into dim_category and dim_department sub-tables joined off dim_product 'to remove redundancy.' The warehouse is columnar (Snowflake) and analysts query product attributes constantly. What do you advise?",
    solution: "Keep it a <b>flat star</b> — leave category and department as denormalized text columns on dim_product. Dimensions are small relative to facts, so the redundancy is cheap, and columnar storage compresses repeated text well. Snowflaking into sub-tables adds joins on every query and complicates BI tools for negligible storage savings. Kimball's default is denormalized dimensions; only snowflake for a concrete reason (an outrigger shared by many dims, or independently-mastered reference data). Optimize dimensions for <b>read simplicity</b>, not normalization purity.",
    stack: ["Snowflake", "Kimball"]
  },
  {
    topic: "datamodeling",
    level: "beginner",
    title: "Model 'products on promotion' with no measure",
    problem: "Marketing wants to know, for any day, which products were on promotion in which stores — and later count 'products promoted but never sold.' There is no dollar amount or quantity to record, just the fact that a promotion condition existed. How do you model this?",
    solution: "Use a <b>factless fact table</b>: <code>fact_promotion_coverage</code> with FKs to dim_date, dim_product, dim_store (and dim_promotion) and <b>no numeric measures</b>. Each row asserts 'this product was on promotion in this store on this day.' You answer questions with <b>COUNT</b> and coverage/anti-join logic, not SUM. To find products promoted but never sold, left-join this factless fact against fact_sales and keep rows with no sales match. Factless facts capture events/conditions that have no measurement but still need to be counted or tested for existence.",
    stack: ["Kimball", "SQL"]
  },

  // ─────────────────────── INTERMEDIATE (8) ───────────────────────
  {
    topic: "datamodeling",
    level: "intermediate",
    title: "Build a Kimball star for retail sales with dbt on Snowflake",
    problem: "Raw orders land in Snowflake from an OLTP Postgres export (normalized: orders, order_lines, customers, products). Analysts need fast 'revenue by product by region by month' with correct historical customer attributes. Design the target model and the dbt pipeline.",
    solution: "Declare grain = <b>one row per order line</b>. Build dim_customer as <b>SCD Type 2</b> (surrogate key, effective/end dates, is_current) via a <b>dbt snapshot</b>; dim_product and dim_date as conformed dimensions with flat hierarchies; carry <code>order_number</code> as a <b>degenerate dimension</b> in the fact. fact_sales holds FKs to each dim plus additive measures (extended_price, quantity, discount), joined to the customer version current at order_date. Layer dbt models: staging → intermediate → dim_/fact_ marts (fact <b>incremental</b> on order_date). Add tests: unique+not_null on surrogate keys and <code>relationships</code> tests from fact FKs to dims to enforce referential integrity. Optionally materialize an OBT mart for the flagship dashboard.",
    stack: ["Snowflake", "dbt", "Postgres", "SQL"]
  },
  {
    topic: "datamodeling",
    level: "intermediate",
    title: "SCD Type 2 with dbt snapshots plus late-arriving CDC",
    problem: "You maintain dim_customer history using dbt snapshots run hourly off a CDC feed. Occasionally a change event for a customer arrives hours late (out of order). The naive snapshot closes the current row at run time and opens a new one, producing versions with wrong effective dates. How do you keep the history correct?",
    solution: "The core issue is that a <b>timestamp-based snapshot strategy</b> must key its effective dates off the source <b>change timestamp</b>, not the dbt run time — configure the snapshot with <code>strategy='timestamp'</code> and <code>updated_at</code> = the CDC commit time. For truly out-of-order arrivals, dbt snapshots alone can't reorder history; move to a warehouse <b>MERGE</b> that, on a late event, inserts the version with <code>effective_date = event_ts</code> and recomputes the affected end_dates/is_current by comparing against neighboring versions of the same natural key. Validate with a test that no two current rows exist per key and that effective/end ranges are contiguous and non-overlapping.",
    stack: ["dbt", "Snowflake", "CDC", "SQL"]
  },
  {
    topic: "datamodeling",
    level: "intermediate",
    title: "Streaming CDC into an SCD Type 2 dimension on Delta",
    problem: "Customer changes stream from a source DB via Debezium → Kafka. You must maintain dim_customer with full history (Type 2) and keep fact joins pointing to the version current at each transaction, in near-real-time. Events can arrive out of order.",
    solution: "Consume the CDC topic with <b>Spark Structured Streaming</b> (or Flink) in micro-batches. For each change key, <b>MERGE</b> into a Delta/Iceberg dimension: close the current row (<code>end_date = change_ts</code>, <code>is_current = false</code>) and insert a new version (new surrogate key, <code>effective_date = change_ts</code>). Handle out-of-order events by comparing the incoming <code>change_ts</code> against the existing version's timestamps <i>before</i> closing rows — an older event must slot into history, not overwrite the newest version. Incoming facts resolve the surrogate key where natural_key matches and <code>event_ts BETWEEN effective_date AND end_date</code>. Snapshot the dimension periodically for BI if downstream tools don't need streaming latency.",
    stack: ["Kafka", "Debezium", "Spark", "Delta Lake"]
  },
  {
    topic: "datamodeling",
    level: "intermediate",
    title: "Model an order lifecycle with an accumulating snapshot",
    problem: "Operations must track each order through placed → picked → shipped → delivered, and report average time-to-ship and time-to-deliver. Milestones complete days apart, and some orders never ship (cancelled). How do you model this and load it?",
    solution: "Use an <b>accumulating snapshot</b> fact: <b>one row per order</b> with a FK to a <b>role-playing dim_date</b> for each milestone (placed_date_key, picked_date_key, shipped_date_key, delivered_date_key) plus lag measures (hours_to_ship, hours_to_deliver). Insert the row at placement with unfilled milestones pointing to an 'Unknown/N/A' date row, then <b>UPDATE in place</b> (a MERGE) as each milestone completes, recomputing lags. Cancelled orders simply keep null/'N/A' milestones. This makes 'average time to ship' a trivial <code>AVG(hours_to_ship)</code>. Note accumulating snapshots require an upsert-capable store (Delta/Snowflake/Iceberg), unlike insert-only transaction facts.",
    stack: ["Kimball", "Snowflake", "dbt"]
  },
  {
    topic: "datamodeling",
    level: "intermediate",
    title: "Drill across Sales and Returns with conformed dimensions",
    problem: "fact_sales and fact_returns are two separate fact tables at different grains. The business wants 'net revenue by customer by month' = sales − returns across both. A junior engineer tries to join the two fact tables directly on customer and gets a fan-out explosion. What's the right approach?",
    solution: "Never join two fact tables directly — that fans out. The enabler is <b>conformed dimensions</b>: ensure both facts reference the <i>same</i> dim_customer and dim_date (identical surrogate keys and labels). Then <b>drill across</b>: aggregate each fact separately to the common grain (customer, month), then combine the two aggregated result sets with a <code>FULL OUTER JOIN</code> (or UNION + GROUP BY) and compute <code>net = COALESCE(sales,0) - COALESCE(returns,0)</code>. You join the <b>conformed results</b>, not the raw facts. This is exactly what the Kimball Bus Matrix plans for — shared dimensions across processes.",
    stack: ["Kimball", "Snowflake", "SQL"]
  },
  {
    topic: "datamodeling",
    level: "intermediate",
    title: "Junk dimension to tame a fact table full of flags",
    problem: "fact_order has sprouted eight low-cardinality flag columns: is_gift (Y/N), order_channel (web/app/store), payment_type (5 values), is_first_order (Y/N), and similar. The fact is getting wide and cluttered with skinny columns, and analysts want to slice by combinations of these. How do you clean this up?",
    solution: "Consolidate the flags into a single <b>junk dimension</b> (dim_order_flags): one row per <i>distinct combination</i> of the flag values, with a surrogate key. The fact now carries <b>one FK</b> instead of eight skinny columns. Because the flags are low-cardinality, the number of realized combinations is small (often far fewer than the Cartesian product — only combinations that actually occur). Analysts still slice by any flag via the dimension. This declutters the fact, improves compression, and centralizes the flag decode logic. Build/refresh the junk dimension in dbt as a distinct-combinations model with a hashed surrogate key.",
    stack: ["Kimball", "dbt", "SQL"]
  },
  {
    topic: "datamodeling",
    level: "intermediate",
    title: "Role-playing dim_date without duplicating the table",
    problem: "fact_order references dates in three roles: order_date, ship_date, and due_date. A modeler proposes building three physical copies of dim_date (dim_order_date, dim_ship_date, dim_due_date) so each can be joined and labeled independently. Storage and maintenance are a concern. Is there a better way?",
    solution: "Don't copy the table — use one physical <b>conformed dim_date</b> referenced three times as a <b>role-playing dimension</b>. The fact carries three date FKs (order_date_key, ship_date_key, due_date_key) all pointing at the same dim_date. Expose each role to BI via a <b>view or alias</b> (e.g. <code>SELECT ... FROM dim_date</code> aliased as order_date_dim) so column labels read naturally. One table means one place to maintain the calendar/holiday logic and guaranteed conformance across roles. Physical copies waste storage and risk the three calendars drifting out of sync.",
    stack: ["Kimball", "Snowflake", "SQL"]
  },
  {
    topic: "datamodeling",
    level: "intermediate",
    title: "Non-additive conversion_rate corrupts a rollup",
    problem: "A marketing mart stores a pre-computed <code>conversion_rate</code> column in fact_daily_channel. A dashboard SUMs it across channels and also AVGs it across days, and both totals are nonsense to the business. What's the root cause and how do you redesign the fact?",
    solution: "conversion_rate is a <b>non-additive</b> measure (a ratio); summing or averaging pre-computed ratios is mathematically invalid — the average of ratios ≠ the ratio of sums. <b>Don't store the ratio.</b> Store its <b>additive components</b> at the fact grain: conversions (numerator) and sessions (denominator). Compute <code>rate = SUM(conversions) / SUM(sessions)</code> at query time or, better, define it once in a <b>semantic layer / dbt metric</b> so every dashboard aggregates correctly across any slice. This is the general fix for any ratio, percentage, or weighted average in a fact table.",
    stack: ["dbt", "Snowflake", "SQL"]
  },

  // ───────────────────────── ADVANCED (6) ─────────────────────────
  {
    topic: "datamodeling",
    level: "advanced",
    title: "Late-arriving fact must hit the right SCD Type 2 version",
    problem: "A batch reload replays six months of old transactions into fact_sales. dim_customer is SCD Type 2. The ETL naively joins each replayed fact to the customer's <code>is_current = true</code> row, so historical sales are now attributed to customers' <i>present-day</i> regions — corrupting last quarter's regional revenue. Diagnose and fix.",
    solution: "The bug is joining a <b>late-arriving fact</b> to the current dimension version instead of the version that was current at the transaction's <b>historical date</b>. Fix the lookup: resolve the surrogate key where <code>natural_key</code> matches and <code>transaction_date BETWEEN effective_date AND end_date</code> — the 'as-was' version. Backfill by re-running the fact load with this temporal join, not <code>is_current</code>. Guard against recurrence with a test asserting every fact's assigned dimension version's date range contains the fact's event date. Also handle the mirror case (<b>late-arriving dimension</b>): if the correct version doesn't exist yet, insert an inferred placeholder row and update it when real attributes land.",
    stack: ["Kimball", "Snowflake", "dbt", "SQL"]
  },
  {
    topic: "datamodeling",
    level: "advanced",
    title: "Star vs OBT — serving a dashboard that misses SLA",
    problem: "An executive dashboard on Databricks joins one fact to eight dimensions and misses its SLA at scale (30s+ p95). Leadership wants sub-3s. You must decide between keeping the star and flattening to One Big Table, and account for SCD history and storage cost.",
    solution: "First <b>profile</b> the query to confirm join cost dominates (not scan or spill). Keep the governed star (dim_/fact_ Delta tables) as the <b>authoritative</b> source for reuse and SCD history. For this dashboard, materialize an <b>OBT</b>: a single wide Delta table pre-joining the fact with only the dimension attributes the dashboard uses, refreshed incrementally by a dbt/Spark job and <b>Z-ordered/clustered</b> on the primary filter (date). The dashboard now scans one columnar table with zero joins, meeting the SLA. Costs: modest storage growth and <b>SCD nuance frozen at build time</b> (the OBT captures whatever version was current at refresh) — acceptable for a serving mart. Document the OBT as derived/non-authoritative so nobody treats it as the model.",
    stack: ["Databricks", "Delta Lake", "dbt", "Spark"]
  },
  {
    topic: "datamodeling",
    level: "advanced",
    title: "Data Vault integration layer under a Kimball consumption layer",
    problem: "A bank has 15 volatile source systems with overlapping customer data, frequent schema churn, and strict auditability/lineage requirements. Analysts still want simple, performant star schemas. Design the end-to-end architecture and say what each layer buys you.",
    solution: "Use <b>two layers</b>. <b>Integration = Data Vault 2.0</b>: Hubs (hub_customer, hub_account on business keys), Links (link_customer_account), Satellites (sat_customer_pii, sat_account_status — <b>insert-only, historized, hash-keyed</b>). This absorbs schema churn from many sources without breaking downstream and gives full audit/lineage. <b>Consumption = Kimball</b>: derive conformed dim_customer (SCD Type 2 built from the satellites' history), dim_account, dim_date, and fact tables as views/materializations off the Vault. Orchestrate with Airflow; build the presentation layer in dbt. The Vault gives compliance and agility; the stars give analysts a friendly, fast model. Don't expose the Vault directly to BI — it's not query-friendly (too many joins).",
    stack: ["Data Vault 2.0", "Snowflake", "Airflow", "dbt"]
  },
  {
    topic: "datamodeling",
    level: "advanced",
    title: "Many-to-many diagnoses: allocation vs impact in a bridge",
    problem: "Each hospital visit in fact_visit has a total cost but maps to multiple diagnoses (many-to-many). Finance wants total cost by diagnosis to reconcile exactly to total visit cost; the clinical team wants 'cost associated with diabetes' where a single visit can fully count toward every diagnosis it touched. One bridge, two contradictory requirements. How?",
    solution: "Insert a <b>bridge table</b> keyed by a diagnosis-group key on the visit; the bridge lists each diagnosis in the group with an <b>allocation factor</b> (weights summing to 1.0 per group). Support both reports from the same structure: for <b>Finance (allocation)</b>, multiply visit cost by the allocation factor so per-diagnosis costs sum back exactly to total visit cost (no double-counting). For <b>Clinical (impact)</b>, report each diagnosis at weight <b>1.0</b> so a visit fully counts toward every diagnosis it involved — totals intentionally exceed visit cost and must not be summed to a grand total. The gotcha: never mix the two in one aggregate, and label impact figures clearly so nobody reconciles them against the P&L.",
    stack: ["Kimball", "Snowflake", "SQL"]
  },
  {
    topic: "datamodeling",
    level: "advanced",
    title: "Fact table skew and explosion from a bad grain choice",
    problem: "A Spark job building fact_pageview_enriched runs for hours and a few tasks straggle indefinitely. Investigation shows the fact was defined at 'one row per pageview per matching campaign' and a handful of always-on campaigns match nearly every pageview, producing a huge fan-out on the join to dim_campaign. Diagnose the modeling error and fix it.",
    solution: "This is a <b>grain and cardinality</b> mistake compounded by <b>join skew</b>. Multiplying pageviews by matching campaigns inflates row count and concentrates work on the few 'always-on' campaign keys — classic hot-key skew, hence the straggler tasks. Fixes, in order: (1) <b>redeclare the grain</b> to one row per pageview and move the many-to-many pageview↔campaign relationship into a <b>bridge table</b> with an allocation factor, so the fact stays at its natural grain. (2) If enrichment must stay denormalized, mitigate skew with <b>salting</b> on the hot campaign keys or a broadcast join if dim_campaign is small. (3) Verify additivity: measures that were correct per-pageview must not now be double-counted across campaign fan-out. The root cause is modeling (grain), not just Spark tuning.",
    stack: ["Spark", "Delta Lake", "Kimball", "SQL"]
  },
  {
    topic: "datamodeling",
    level: "advanced",
    title: "SCD Type 6 for as-was and as-is sales-territory reporting",
    problem: "Sales reps get reassigned to territories over time. Finance needs commissions attributed to the territory a rep <i>had when the sale happened</i> (as-was), while the current VP wants a pipeline view rolling all historical sales up to each rep's <i>present</i> territory (as-is). Both must come from one dim_rep without re-joining differently per query. Design it.",
    solution: "Use <b>SCD Type 6</b> (hybrid 1+2+3). Keep <b>Type 2</b> versioned rows so each sale's surrogate key links to the rep's territory <b>at sale time</b> (as-was → satisfies Finance/commissions). On <i>every</i> version, also carry a <b>Type 1 'current_territory'</b> column that you overwrite on all of a rep's rows whenever they move (as-is → satisfies the VP's present-day rollup). One fact join then answers both: group by the versioned <code>territory</code> for as-was, or by <code>current_territory</code> for as-is — no second join, no separate model. The maintenance gotcha: a reassignment must <b>update current_territory across all historical versions</b> of that rep, which the load logic must handle idempotently. This is why Type 6 exists — dual-perspective reporting from a single dimension.",
    stack: ["Kimball", "dbt", "Snowflake"]
  }
);
