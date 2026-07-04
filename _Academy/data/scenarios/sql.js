window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "sql",
    level: "beginner",
    title: "Keep only the latest row per key",
    problem: "A <code>customers_raw</code> table in Snowflake has multiple rows per <code>customer_id</code> because a CDC feed appends every update. You need exactly one row per customer — the most recent — for a downstream dbt model. What SQL do you write, and what's the one detail that makes the result deterministic?",
    solution: "Use <code>ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC)</code> and keep <code>rn = 1</code>; in Snowflake collapse the wrapping subquery with <code>QUALIFY</code>. The load-bearing detail is a <b>deterministic tiebreaker</b>: if two rows share the same <code>updated_at</code>, add a second ORDER BY key (e.g. <code>, _load_seq DESC</code>) or the winner is arbitrary and can flip between runs. Prefer <code>ROW_NUMBER</code> over <code>DISTINCT</code> here because you want a specific row's full payload, not just distinct values. <ul><li><code>QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC, _load_seq DESC) = 1</code></li></ul>",
    stack: ["Snowflake", "dbt"]
  },
  {
    topic: "sql",
    level: "beginner",
    title: "Find customers who never ordered",
    problem: "Marketing wants every customer in <code>customers</code> who has zero rows in <code>orders</code>. A teammate wrote <code>WHERE customer_id NOT IN (SELECT customer_id FROM orders)</code> and it returned <b>nothing</b>, even though thousands of customers never ordered. What went wrong and how do you fix it?",
    solution: "The <code>orders.customer_id</code> column contains at least one <b>NULL</b>. In three-valued logic, <code>NOT IN</code> against a set containing NULL evaluates to <code>NULL</code> (never true) for every row, so you get zero rows — a classic silent bug. Rewrite as an <b>anti-join</b> with <code>NOT EXISTS</code> (NULL-safe) or a <code>LEFT JOIN ... WHERE o.customer_id IS NULL</code>. <ul><li><code>SELECT c.* FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id)</code></li></ul>",
    stack: ["PostgreSQL"]
  },
  {
    topic: "sql",
    level: "beginner",
    title: "Running total of daily revenue",
    problem: "You need a cumulative revenue column on a <code>daily_sales(d, amt)</code> table for a dashboard. A colleague wrote <code>SUM(amt) OVER (ORDER BY d)</code> and the numbers look right most days but jump wrong on days that share a date with a correction row. Why, and what's the fix?",
    solution: "With <code>ORDER BY</code> but no explicit frame, the default is <code>RANGE UNBOUNDED PRECEDING AND CURRENT ROW</code>. RANGE treats <b>all rows tied on the ORDER BY value as peers</b>, so two rows with the same date each get the full sum through that date — the running total is inflated/duplicated on tie days. Always write an explicit <b>ROWS</b> frame for cumulative sums. <ul><li><code>SUM(amt) OVER (ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)</code></li></ul>",
    stack: ["PostgreSQL"]
  },
  {
    topic: "sql",
    level: "beginner",
    title: "Guard a rate metric against divide-by-zero",
    problem: "An average-order-value metric <code>revenue / orders</code> throws <i>division by zero</i> for new stores with zero orders in a period, failing the whole nightly job. You want those stores to show a blank/NULL AOV instead of crashing. What's the idiomatic SQL?",
    solution: "Wrap the denominator in <code>NULLIF(orders, 0)</code>: when <code>orders = 0</code> it returns NULL, and <code>x / NULL</code> is NULL rather than an error. Don't use <code>CASE WHEN orders = 0 THEN NULL ELSE revenue/orders END</code> unless you like the verbosity — <code>NULLIF</code> is the standard one-liner and portable across Snowflake/BigQuery/Postgres. If the dashboard needs a zero instead of a blank, wrap the whole thing in <code>COALESCE(..., 0)</code>. <ul><li><code>revenue / NULLIF(orders, 0) AS aov</code></li></ul>",
    stack: ["Snowflake"]
  },
  {
    topic: "sql",
    level: "beginner",
    title: "Filter groups, not rows",
    problem: "You want product categories that have <b>more than 100 orders</b>. A teammate wrote <code>SELECT category, COUNT(*) FROM orders WHERE COUNT(*) > 100 GROUP BY category</code> and got a syntax error. Explain the error and write the correct query.",
    solution: "<code>WHERE</code> runs in logical step 3, <b>before</b> <code>GROUP BY</code> and aggregation, so it cannot reference <code>COUNT(*)</code>. Filtering an <i>aggregate</i> belongs in <code>HAVING</code>, which runs after grouping. Use <code>WHERE</code> for row-level predicates (e.g. a date range) and <code>HAVING</code> for group-level ones. <ul><li><code>SELECT category, COUNT(*) FROM orders GROUP BY category HAVING COUNT(*) > 100</code></li></ul> Combine both when you need to pre-filter rows cheaply before grouping.",
    stack: ["BigQuery"]
  },
  {
    topic: "sql",
    level: "beginner",
    title: "Portable pivot without PIVOT syntax",
    problem: "You need quarterly revenue as four columns (q1..q4) from a long <code>sales(product, quarter, revenue)</code> table, and the same query must run in both Snowflake and BigQuery, whose native <code>PIVOT</code> syntaxes differ. What approach guarantees portability?",
    solution: "Use <b>conditional aggregation</b> instead of dialect-specific <code>PIVOT</code>: one <code>SUM(CASE WHEN quarter='Qn' THEN revenue END)</code> per output column, grouped by product. This is ANSI SQL and runs identically in Postgres, Snowflake, BigQuery, and Spark SQL. NULLs from non-matching branches are ignored by <code>SUM</code>, so absent quarters come out NULL (wrap in <code>COALESCE(...,0)</code> if you want zeros). <ul><li><code>SUM(CASE WHEN quarter='Q1' THEN revenue END) AS q1, ...</code></li></ul>",
    stack: ["Snowflake", "BigQuery"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "sql",
    level: "intermediate",
    title: "Idempotent dedup in a dbt incremental model",
    problem: "Kafka lands raw order events into Snowflake via Snowpipe with <b>at-least-once</b> delivery, so the same <code>order_id</code> arrives multiple times, sometimes across different micro-batches. A dbt incremental model must be re-runnable without ever creating duplicates in the target, at ~50M new events/day. How do you design it?",
    solution: "Filter to fresh rows with <code>is_incremental()</code> on <code>loaded_at</code> to bound the scan, then dedup with <code>QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY loaded_at DESC) = 1</code>. Critically, set <code>incremental_strategy='merge'</code> with <code>unique_key='order_id'</code> so MERGE <b>upserts</b> — a late duplicate arriving in a later run updates rather than appends. Window-dedup alone isn't enough because duplicates can straddle run boundaries; MERGE on the natural key is what makes it truly idempotent. Add a dbt <code>unique</code> test on <code>order_id</code> to fail the build if the invariant ever breaks.",
    stack: ["Kafka", "Snowpipe", "Snowflake", "dbt", "Airflow"]
  },
  {
    topic: "sql",
    level: "intermediate",
    title: "Sessionize a clickstream (30-min gap)",
    problem: "From an <code>events(user_id, event_ts)</code> table you must assign a <code>session_id</code> where any gap of more than 30 minutes since the previous event starts a new session. It has to run identically in Postgres for dev and Spark SQL in prod. What's the pattern?",
    solution: "This is a <b>gaps-and-islands</b> variant. Per user ordered by time, use <code>LAG(event_ts)</code> to get the previous event; flag a new session when <code>event_ts - prev > INTERVAL '30 min'</code> OR the previous is NULL (first event). Then take a <b>running SUM of that flag</b> as the session id — the cumulative count of boundaries uniquely numbers each island. Both the LAG and the running SUM are standard window functions, so it's portable. Watch the frame: the running SUM needs an ordered window per user; the flag's SUM defaults are fine because it's monotonic, but be explicit if reviewers are strict.",
    stack: ["Spark SQL", "Databricks", "PostgreSQL", "Airflow"]
  },
  {
    topic: "sql",
    level: "intermediate",
    title: "Top-N per group with correct tie handling",
    problem: "A dashboard needs the <b>top 3 products by revenue per category</b>. Product marketing insists that if products tie at the 3rd spot, <b>all</b> tied products should show (so a category might display 4 rows). Which window function do you pick, and how would the requirement change your choice?",
    solution: "Use <code>DENSE_RANK() OVER (PARTITION BY category ORDER BY revenue DESC) <= 3</code>. <code>DENSE_RANK</code> gives tied rows the same rank, so ties at rank 3 all pass — exactly the requirement. <code>ROW_NUMBER() <= 3</code> would arbitrarily keep exactly 3 and silently drop a tied product; <code>RANK()</code> would leave gaps but still surface ties (also acceptable here). The decision is driven by the tie policy: <b>exactly N</b> → ROW_NUMBER; <b>include ties</b> → DENSE_RANK/RANK. Wrap in a CTE/subquery (or QUALIFY) since you can't filter a window result in WHERE.",
    stack: ["BigQuery", "dbt"]
  },
  {
    topic: "sql",
    level: "intermediate",
    title: "Login streaks with gaps-and-islands",
    problem: "Given <code>logins(user_id, login_date)</code>, compute each user's <b>consecutive-day login streaks</b> (start, end, length). Duplicate logins on the same day exist. What's the classic trick, and what must you do about the duplicates first?",
    solution: "First <code>SELECT DISTINCT user_id, login_date</code> — duplicate same-day rows would corrupt the row-number arithmetic. Then apply the islands trick: <code>login_date - ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY login_date)</code> is <b>constant within a consecutive run</b> because both climb in lockstep; a missing day shifts the difference. Group by <code>(user_id, that_difference)</code> and take <code>MIN</code>/<code>MAX</code>/<code>COUNT(*)</code>. Cast the date subtraction to int where the dialect returns an interval. This is O(n log n) (one sort) versus an expensive self-join approach.",
    stack: ["Snowflake", "dbt"]
  },
  {
    topic: "sql",
    level: "intermediate",
    title: "Year-over-year growth with a date spine",
    problem: "You need YoY revenue growth per product per month. Using <code>LAG(revenue, 12)</code> gives visibly wrong percentages for products that had months with <b>zero sales</b> (and thus no row). Why does the offset break, and how do you fix it correctly?",
    solution: "<code>LAG(revenue, 12)</code> offsets by <b>12 physical rows</b>, not 12 calendar months. If a product is missing rows for months with no sales, the 12-row offset lands on the wrong month and the comparison misaligns. Fix by <b>cross-joining the product list to a complete month spine</b> and LEFT JOINing sales, so every product has a contiguous monthly row (revenue 0/NULL where absent); then <code>LAG(...,12)</code> is aligned. Compute growth as <code>(rev - prev) / NULLIF(prev, 0)</code> to guard against zero-base months. Alternatively join on <code>month = add_months(cur, -12)</code> which is offset-independent but costlier.",
    stack: ["BigQuery", "dbt"]
  },
  {
    topic: "sql",
    level: "intermediate",
    title: "Above-dept-average: correlated subquery vs window",
    problem: "You must list employees earning above their department's average salary over a 5M-row table. The obvious correlated subquery <code>WHERE salary > (SELECT AVG(salary) FROM emp e2 WHERE e2.dept = e.dept)</code> is slow. What's the faster rewrite and why?",
    solution: "Rewrite with a <b>window function</b>: compute <code>AVG(salary) OVER (PARTITION BY dept)</code> once per row in a CTE, then filter <code>salary > dept_avg</code> in an outer query. The correlated version conceptually re-scans the department per outer row (O(n×m)); modern optimizers sometimes rewrite it into a hash aggregate + join, but the window form guarantees a <b>single pass with one partition-wise aggregate</b> and is clearer. You still need the outer query because the window result isn't referenceable in WHERE. On columnar warehouses the window form also avoids repeated column re-scans.",
    stack: ["PostgreSQL", "Snowflake"]
  },
  {
    topic: "sql",
    level: "intermediate",
    title: "Subtotals in one pass with ROLLUP",
    problem: "A finance report needs revenue by (region, product), plus per-region subtotals, plus a grand total — all in one result set for a single dashboard query. Running three separate GROUP BY queries and UNION-ing them is ugly and scans the fact three times. What's better?",
    solution: "Use <code>GROUP BY ROLLUP(region, product)</code>: it computes <code>(region, product)</code>, <code>(region)</code> subtotals, and <code>()</code> the grand total in <b>one scan</b>. Subtotal rows carry NULL in the rolled-up columns, which is ambiguous if a real region/product is NULL — use <code>GROUPING(product) = 1</code> to detect a subtotal row and label it 'All Products'. Prefer <code>GROUPING SETS</code> if you want only a specific subset of aggregations rather than the full hierarchy. This is far cheaper than UNION-ing separate aggregates.",
    stack: ["Snowflake", "BigQuery"]
  },
  {
    topic: "sql",
    level: "intermediate",
    title: "Detect a silent join fan-out",
    problem: "After a teammate added a LEFT JOIN from <code>orders</code> to a <code>shipments</code> table, <code>SUM(order_amount)</code> in a report jumped 30% overnight with no new orders. Nothing errored. What almost certainly happened, and how do you prove and fix it?",
    solution: "A <b>fan-out</b>: <code>shipments</code> has multiple rows per order (split shipments), so the LEFT JOIN duplicated each order row once per shipment, inflating the <code>SUM</code>. Prove it by checking the join grain: <code>SELECT order_id, COUNT(*) FROM shipments GROUP BY order_id HAVING COUNT(*) > 1</code>. Fix by joining at the right grain — <b>pre-aggregate shipments to one row per order</b> before joining, or use a <code>WHERE EXISTS</code> semi-join if you only need existence, not shipment columns. The lesson: any LEFT JOIN feeding an aggregate must be confirmed one-to-one on the aggregation key.",
    stack: ["PostgreSQL", "dbt"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "sql",
    level: "advanced",
    title: "Point-in-time join to a Type-2 SCD at scale",
    problem: "You must attribute each of 3B order events to the customer <b>tier that was in effect at order time</b>, joining to a Type-2 SCD dimension (<code>valid_from</code>, <code>valid_to</code>, <code>is_current</code>). A naive range join is producing duplicates for some orders and running for hours. What's wrong and how do you make it correct and fast?",
    solution: "Duplicates mean the SCD2 has <b>overlapping validity intervals</b> for a key (a bookkeeping bug) — an order timestamp matches two versions. First enforce non-overlapping half-open intervals: <code>event_ts >= valid_from AND event_ts < COALESCE(valid_to, TIMESTAMP '9999-12-31')</code>; using <code>BETWEEN</code> (inclusive on both ends) double-counts at boundaries. For speed, a <b>range join is not an equi-join</b>, so it can't hash cleanly and degrades to nested loops on huge inputs — cluster/partition the dimension by key, broadcast it if small, or pre-resolve tier via an as-of join in Spark. Add a dbt test asserting one dimension row per (key, event_ts).",
    stack: ["Snowflake", "Spark SQL", "dbt snapshots", "Airflow"]
  },
  {
    topic: "sql",
    level: "advanced",
    title: "Skewed distributed join hotspot",
    problem: "A Spark SQL join of a 10B-row events fact to a users dimension runs 90% of its stage in a handful of straggler tasks; the rest finish in minutes. The join key is <code>user_id</code>, and ~35% of events have <code>user_id = 0</code> (a sentinel for anonymous). How do you diagnose and fix this?",
    solution: "This is <b>data skew</b>: one key value (the sentinel) hashes all its rows to one partition, so one reducer does a third of the work while others idle — the stragglers <i>are</i> the skew. Confirm via the Spark UI's per-task shuffle-read sizes. Fixes, in order: (1) <b>handle the sentinel separately</b> — filter <code>user_id = 0</code> out, process it without a join (anonymous has no user attributes anyway), UNION back. (2) <b>Salt</b> remaining hot keys: append a random <code>0..N</code> suffix to the fact key and explode the dimension row N-fold, join on the salted key, then aggregate. (3) If the dimension is small, <b>broadcast</b> it to avoid the shuffle entirely. Enable AQE skew-join handling as a backstop, but attacking the sentinel is the biggest win.",
    stack: ["Spark SQL", "Databricks", "Kafka", "Airflow"]
  },
  {
    topic: "sql",
    level: "advanced",
    title: "A CTE that quietly full-scans in Postgres",
    problem: "In Postgres 11, a query <code>WITH recent AS (SELECT * FROM events) SELECT * FROM recent WHERE event_id = 42</code> against a 500M-row indexed table takes 40 seconds, while querying the base table directly is instant. The plan shows a Seq Scan inside the CTE. What's happening and what are your options?",
    solution: "In Postgres &lt;12 (and any version with the <code>MATERIALIZED</code> keyword), a CTE is an <b>optimization fence</b>: it's computed once into a temp result and the outer <code>WHERE event_id = 42</code> predicate <b>cannot be pushed down</b> into it, so the whole table materializes before filtering. Options: (1) inline the logic as a subquery/derived table so the predicate pushes to the index; (2) upgrade to Postgres 12+, which inlines non-recursive, single-reference CTEs by default; (3) explicitly write <code>WITH recent AS NOT MATERIALIZED (...)</code> on 12+. The gotcha inverts on warehouses (Snowflake/BigQuery) which always inline — there the fence never existed. Also always bound recursive CTEs to avoid runaway.",
    stack: ["PostgreSQL"]
  },
  {
    topic: "sql",
    level: "advanced",
    title: "Runaway cost on a partitioned BigQuery fact",
    problem: "A dbt model joining a 2B-row partitioned events fact to a dimension suddenly costs 8x more and scans terabytes after a refactor, even though the logic is 'the same'. The table is partitioned by <code>DATE(event_ts)</code>. What likely broke partition pruning, and what do you check?",
    solution: "BigQuery bills by <b>bytes scanned</b>, and cost explosions almost always mean <b>pruning was lost</b>. Common causes after a refactor: (1) the partition filter now wraps the column in a function — <code>WHERE DATE(event_ts) = ...</code> may be fine but <code>WHERE some_func(event_ts) ...</code> or filtering a <b>derived/aliased</b> timestamp defeats pruning; (2) the filter moved to a dimension column so no partition predicate reaches the fact; (3) a <code>SELECT *</code> crept in, and columnar billing charges per column scanned. Check the dry-run bytes estimate, ensure a literal or bounded predicate directly on the partition column, restore clustering on the join/filter keys, and select only needed columns. Snowflake analog: a lost clustering benefit + spilling on an undersized warehouse.",
    stack: ["BigQuery", "dbt", "Airflow"]
  },
  {
    topic: "sql",
    level: "advanced",
    title: "Diagnose a slow plan from EXPLAIN",
    problem: "A Postgres report join between <code>orders</code> (200M rows) and <code>customers</code> (5M rows) filtered on <code>orders.status = 'shipped'</code> regressed from 2s to 3 minutes with no query change. <code>EXPLAIN ANALYZE</code> shows a Nested Loop with estimated rows 1,200 but actual rows 4.1M, plus a Seq Scan on orders. Walk the diagnosis and fix.",
    solution: "Read bottom-up. The tell is the <b>huge estimate-vs-actual gap</b> (1.2K est vs 4.1M actual): the planner thinks the filtered set is tiny, so it picks a <b>Nested Loop</b> (great for a small outer, catastrophic here at O(n×m)) and skips the index. Root cause is almost always <b>stale statistics</b> — run <code>ANALYZE orders</code> (or fix autovacuum) so the planner sees the real selectivity of <code>status='shipped'</code> and switches to a <b>hash join</b>. The Seq Scan on orders may be legitimate if 'shipped' is a large fraction of rows; if it's selective, a partial/composite index on <code>(status, customer_id)</code> helps. Verify with a fresh <code>EXPLAIN (ANALYZE, BUFFERS)</code> that the join flipped to hash and estimates now track actuals.",
    stack: ["PostgreSQL"]
  },
  {
    topic: "sql",
    level: "advanced",
    title: "Cross-warehouse migration reconciliation",
    problem: "You're cutting a critical table over from Postgres to BigQuery. Before flipping consumers you must prove the two copies are <b>byte-for-byte equivalent</b>, catching both missing rows and silent value drift, across ~800M rows without eyeballing anything. What's the reconciliation design and its edge cases?",
    solution: "Compute a <b>deterministic row hash</b> per side over the business columns, <code>FULL OUTER JOIN</code> the two snapshots on the primary key, and return only mismatches: rows present on one side only, or matching keys with differing hashes. <b>Zero rows returned = reconciled.</b> The edge cases are what make this hard: normalize <b>type and formatting differences</b> before hashing (Postgres <code>numeric</code> vs BQ <code>NUMERIC</code> trailing zeros, timestamp precision/timezone, NULL vs empty string, float rounding, collation) or you'll get false diffs; hash a canonical string with explicit casts and a fixed NULL sentinel. Wire it into a dbt test / Great Expectations so cutover is <b>blocked on any diff</b>, and run it against a frozen snapshot so ongoing writes don't create phantom mismatches.",
    stack: ["PostgreSQL", "BigQuery", "Great Expectations", "Dagster"]
  }
);
