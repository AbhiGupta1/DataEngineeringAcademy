# Advanced SQL for Data Engineering — Complete Study Guide

## Overview

SQL is the lingua franca of data engineering. Even in a world of Spark, dbt, Snowflake, and BigQuery, **the transformation logic underneath is almost always SQL** — dbt compiles to SQL, Spark exposes Spark SQL, and every cloud warehouse is a SQL engine. Mastering *advanced* SQL (window functions, CTEs, gaps-and-islands, query optimization) is what separates someone who can write `SELECT * FROM t` from someone who can build a correct, performant, cost-controlled analytics layer.

**The problem it solves.** Declarative set-based data manipulation. You describe *what* result you want; the engine's optimizer decides *how* to compute it (join order, index use, parallelism). This is why SQL scales from a laptop Postgres to a petabyte BigQuery table with the *same* language.

**Where it sits in a modern data platform.** SQL is the transformation layer:
- **Ingestion** (Kafka/Fivetran/Airbyte) lands raw data → **warehouse/lakehouse** (Snowflake/BigQuery/Databricks) → **SQL transforms** (dbt models, stored procs, views) build staging → intermediate → marts → **BI/ML** consume it.
- Orchestrated by **Airflow/Dagster**, tested by **dbt tests / Great Expectations**, and the modeling patterns (dedup, SCD2, incremental) are all SQL.

**When to use SQL.** Set-based transformations, aggregations, joins, analytics over tabular data at any scale. Deduplication, sessionization, cohort analysis, funnel logic.

**When to avoid / reach for something else.** Row-by-row imperative logic, complex ML feature pipelines with UDFs, unstructured/nested-heavy processing, or when you need general-purpose code (use Spark/Python). Also avoid SQL for very deep procedural loops — recursive CTEs handle graphs but Python is often clearer.

---

## Core Concepts

### Logical query processing order

SQL is written in one order but **logically evaluated in another**. Understanding this explains *why* you cannot use a `SELECT` alias in `WHERE`, but can in `ORDER BY`, and why `WHERE` filters before aggregation while `HAVING` filters after.

| Step | Clause | What happens |
|------|--------|--------------|
| 1 | `FROM` / `JOIN` | Build the cartesian/joined row set |
| 2 | `ON` | Apply join predicates |
| 3 | `WHERE` | Filter individual rows (no aggregates, no aliases) |
| 4 | `GROUP BY` | Collapse rows into groups |
| 5 | `HAVING` | Filter groups (can use aggregates) |
| 6 | `SELECT` | Evaluate expressions, window functions, assign aliases |
| 7 | `DISTINCT` | Remove duplicates |
| 8 | `ORDER BY` | Sort (can use SELECT aliases) |
| 9 | `LIMIT` / `OFFSET` / `FETCH` | Slice the result |

Key consequences: **window functions run at step 6**, so you can't put them in `WHERE` — you must wrap the query in a CTE/subquery. Aliases defined in `SELECT` are unavailable in `WHERE`/`GROUP BY`/`HAVING` (in most dialects) but available in `ORDER BY`.

### Joins

| Join | Returns | Notes |
|------|---------|-------|
| `INNER JOIN` | Rows matching in both | Default `JOIN` |
| `LEFT OUTER JOIN` | All left + matched right (NULLs for unmatched) | Most common in DE for enrichment |
| `RIGHT OUTER JOIN` | All right + matched left | Rare — flip to LEFT for readability |
| `FULL OUTER JOIN` | All rows from both, NULLs where unmatched | Reconciliation / diffs |
| `CROSS JOIN` | Cartesian product | Date spines, generating combinations |
| **Semi join** | Left rows that *have* a match | `WHERE EXISTS` / `IN` |
| **Anti join** | Left rows with *no* match | `WHERE NOT EXISTS` / `LEFT JOIN ... IS NULL` |
| `SELF JOIN` | Table joined to itself | Hierarchies, comparing rows to other rows |

Semi/anti joins do **not** duplicate left rows even if multiple right matches exist — a critical difference from `INNER JOIN`, which fans out. Prefer `NOT EXISTS` over `NOT IN` because `NOT IN` returns *no rows* if the subquery contains a single NULL (three-valued logic trap).

### Window functions

Window functions compute a value **per row over a related set of rows** without collapsing them (unlike `GROUP BY`). Anatomy: `func() OVER (PARTITION BY ... ORDER BY ... frame)`.

| Function | Use |
|----------|-----|
| `ROW_NUMBER()` | Unique sequential number; **ties broken arbitrarily** — the dedup workhorse |
| `RANK()` | Ranking with gaps after ties (1,2,2,4) |
| `DENSE_RANK()` | Ranking without gaps (1,2,2,3) |
| `NTILE(n)` | Split into n buckets (quartiles, deciles) |
| `LEAD(col, n)` / `LAG(col, n)` | Value from following / preceding row — deltas, gaps |
| `FIRST_VALUE` / `LAST_VALUE` / `NTH_VALUE` | Value at frame boundary |
| `SUM/AVG/COUNT ... OVER` | Running totals, moving averages |

**Frames: `ROWS` vs `RANGE`.** A frame defines which rows the aggregate sees, relative to the current row.
- `ROWS` counts **physical rows**: `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW` = exactly 3 rows.
- `RANGE` counts **logical value ranges** — rows with the *same ORDER BY value* are treated as peers. `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` includes *all* rows tied on the current value, which can inflate running totals unexpectedly on duplicate dates.
- **Gotcha:** the default frame when you specify `ORDER BY` but no explicit frame is `RANGE UNBOUNDED PRECEDING TO CURRENT ROW`. For a true row-based running total, always write `ROWS`. `LAST_VALUE` with the default frame returns the current row, not the partition's last — use `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`.

### CTEs & recursive CTEs

A **Common Table Expression** (`WITH name AS (...)`) is a named, scoped subquery that improves readability and lets you reference the same logical block. In most modern warehouses CTEs are inlined by the optimizer (not materialized), so they don't force a performance penalty — but Postgres historically materialized them (pre-12) and still does with `MATERIALIZED`.

**Recursive CTEs** iterate: an *anchor* member (base case) `UNION ALL` a *recursive* member that references the CTE itself, until it returns no rows. Used for hierarchies (org charts, BOM explosions), graph traversal, and generating series/date spines.

### Subqueries & correlated subqueries

- **Scalar subquery**: returns one value, usable anywhere an expression is.
- **Non-correlated subquery**: runs once, independent of the outer query.
- **Correlated subquery**: references the outer row, so it (conceptually) runs *per outer row* — powerful but can be slow. Optimizers often rewrite `EXISTS`/`IN` correlated subqueries into semi-joins.

### Aggregation: GROUP BY, GROUPING SETS / ROLLUP / CUBE, HAVING

- `GROUP BY` collapses rows; every non-aggregated `SELECT` column must be grouped.
- `HAVING` filters *after* aggregation (`WHERE` filters before).
- `GROUPING SETS` computes multiple groupings in one pass: `GROUP BY GROUPING SETS ((a,b),(a),())`.
- `ROLLUP(a,b)` = hierarchical subtotals: `(a,b),(a),()`. Great for subtotal + grand-total reports.
- `CUBE(a,b)` = all combinations: `(a,b),(a),(b),()`.
- `GROUPING(col)` returns 1 if the column was rolled up (NULL from aggregation) vs a genuine NULL.

### PIVOT / UNPIVOT

Reshape long ↔ wide. `PIVOT` turns row values into columns (rows→cols, e.g. months across the top). `UNPIVOT` does the reverse. Syntax varies wildly by dialect; the portable approach is conditional aggregation: `SUM(CASE WHEN month='Jan' THEN amt END) AS jan`.

### Set operations

`UNION` (distinct), `UNION ALL` (keeps duplicates — faster, no dedup sort), `INTERSECT`, `EXCEPT`/`MINUS`. Column count and compatible types must match. Use `UNION ALL` unless you specifically need dedup.

### NULL handling

NULL means *unknown*. Three-valued logic: `NULL = NULL` is **NULL (not true)**; use `IS NULL`. Aggregates *skip* NULLs (`AVG` denominator excludes them). `COALESCE(a,b,c)` returns first non-NULL; `NULLIF(a,b)` returns NULL if equal (classic divide-by-zero guard: `x / NULLIF(y,0)`).

### Date/time

Truncation (`DATE_TRUNC('month', ts)`), extraction (`EXTRACT(dow FROM ts)`), arithmetic (`ts + INTERVAL '1 day'`), differencing (`DATEDIFF` / `DATE_DIFF`). Beware timezone semantics — `TIMESTAMP` vs `TIMESTAMPTZ`.

---

## Architecture

How a SQL query becomes results, and where SQL lives in the platform:

```
        SQL text
           |
     ┌─────▼──────┐
     │   PARSER   │  syntax → AST
     └─────┬──────┘
     ┌─────▼──────┐
     │  BINDER    │  resolve tables/columns (catalog), types
     └─────┬──────┘
     ┌─────▼──────┐
     │  OPTIMIZER │  logical rewrites (predicate pushdown, join reorder,
     │ (cost/rule)│  column pruning) → physical plan (index vs scan,
     └─────┬──────┘  hash vs merge vs nested-loop join)
     ┌─────▼──────┐
     │  EXECUTOR  │  runs the physical plan over storage
     └─────┬──────┘
        results

Platform placement:
  Kafka/Fivetran ─► RAW (warehouse) ─► [ dbt / SQL models ] ─► staging ─► marts ─► BI/ML
                                            ▲
                              Airflow/Dagster schedules,
                              dbt tests validate
```

**Join algorithms the optimizer picks:**
- **Hash join** — build hash table on smaller side, probe with larger. Best for large equi-joins.
- **Merge join** — both inputs sorted on the key, walk together. Good when data is already sorted/indexed.
- **Nested-loop join** — for each outer row scan inner. Fine for tiny tables or with an index on the inner key; catastrophic on two big unindexed tables.

**Indexes** (OLTP row stores like Postgres): B-tree (default, range + equality + ordering), Hash (equality only), GIN (arrays/JSONB/full-text), BRIN (huge naturally-ordered tables). Composite index column order matters — the **leftmost-prefix rule** means `(a,b)` serves `WHERE a=` and `WHERE a= AND b=` but not `WHERE b=` alone. Cloud columnar warehouses (Snowflake/BigQuery) don't use classic indexes — they rely on **partitioning, clustering, micro-partition pruning, and column pruning**.

---

## Hands-on / Code

### Logical order in action — window functions can't go in WHERE

```sql
-- WRONG: window function evaluated at SELECT (step 6), not available in WHERE (step 3)
-- SELECT *, ROW_NUMBER() OVER (...) rn FROM t WHERE rn = 1;   -- ERROR

-- RIGHT: wrap in a CTE / subquery
WITH ranked AS (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts DESC) AS rn
  FROM orders
)
SELECT * FROM ranked WHERE rn = 1;   -- latest order per customer
```

### Joins — semi vs anti

```sql
-- SEMI JOIN: customers who placed at least one order (no fan-out)
SELECT c.*
FROM customers c
WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id);

-- ANTI JOIN: customers who NEVER ordered
SELECT c.*
FROM customers c
LEFT JOIN orders o ON o.customer_id = c.id
WHERE o.customer_id IS NULL;
-- (or WHERE NOT EXISTS (...); prefer NOT EXISTS over NOT IN due to NULL trap)
```

### Window functions — running total, moving average, deltas

```sql
SELECT
  order_date,
  amount,
  -- running total (explicit ROWS frame — do NOT rely on default RANGE)
  SUM(amount) OVER (ORDER BY order_date
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total,
  -- 7-day moving average
  AVG(amount) OVER (ORDER BY order_date
                    ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)         AS ma_7,
  -- day-over-day change
  amount - LAG(amount) OVER (ORDER BY order_date)                     AS dod_change,
  ROW_NUMBER() OVER (ORDER BY amount DESC)                            AS rn,
  RANK()       OVER (ORDER BY amount DESC)                            AS rnk,
  DENSE_RANK() OVER (ORDER BY amount DESC)                            AS drnk
FROM daily_sales;
```

### Recursive CTE — org hierarchy & date spine

```sql
-- Employee hierarchy: level of each employee under the CEO
WITH RECURSIVE org AS (
  SELECT id, name, manager_id, 1 AS lvl
  FROM employees WHERE manager_id IS NULL          -- anchor
  UNION ALL
  SELECT e.id, e.name, e.manager_id, o.lvl + 1
  FROM employees e JOIN org o ON e.manager_id = o.id  -- recursive
)
SELECT * FROM org ORDER BY lvl, name;

-- Date spine (Postgres has generate_series; portable via recursion)
WITH RECURSIVE dates AS (
  SELECT DATE '2025-01-01' AS d
  UNION ALL
  SELECT d + INTERVAL '1 day' FROM dates WHERE d < DATE '2025-12-31'
)
SELECT d FROM dates;
```

### Deduplication pattern (keep latest per key)

```sql
-- QUALIFY (Snowflake/BigQuery/Databricks) — no subquery needed
SELECT *
FROM events
QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY loaded_at DESC) = 1;

-- Portable (Postgres etc.)
WITH d AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY loaded_at DESC) rn
  FROM events
)
SELECT * EXCEPT(rn) FROM d WHERE rn = 1;   -- (SELECT * EXCEPT is BQ/Snowflake)
```

### Gaps-and-islands (consecutive-day streaks)

```sql
-- Find login streaks per user. Trick: (row_number) - (dense day index) is
-- CONSTANT within a consecutive run, so group by that constant.
WITH marked AS (
  SELECT user_id, login_date,
         login_date
           - (ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY login_date))::int AS grp
  FROM (SELECT DISTINCT user_id, login_date FROM logins) s
)
SELECT user_id,
       MIN(login_date) AS streak_start,
       MAX(login_date) AS streak_end,
       COUNT(*)        AS streak_len
FROM marked
GROUP BY user_id, grp
ORDER BY user_id, streak_start;
```

### Top-N per group

```sql
-- Top 3 products by revenue within each category
SELECT category, product, revenue
FROM (
  SELECT category, product, revenue,
         DENSE_RANK() OVER (PARTITION BY category ORDER BY revenue DESC) AS rk
  FROM product_sales
) t
WHERE rk <= 3;
```

### GROUPING SETS / ROLLUP / CUBE

```sql
SELECT region, product,
       SUM(sales) AS total,
       GROUPING(region) AS is_region_total
FROM sales
GROUP BY ROLLUP (region, product);   -- (region,product), (region), () grand total
```

### Pivot — portable conditional aggregation

```sql
SELECT
  product,
  SUM(CASE WHEN quarter = 'Q1' THEN revenue END) AS q1,
  SUM(CASE WHEN quarter = 'Q2' THEN revenue END) AS q2,
  SUM(CASE WHEN quarter = 'Q3' THEN revenue END) AS q3,
  SUM(CASE WHEN quarter = 'Q4' THEN revenue END) AS q4
FROM sales GROUP BY product;
```

### EXPLAIN plan

```sql
EXPLAIN (ANALYZE, BUFFERS)          -- Postgres: actual timings + IO
SELECT * FROM orders o JOIN customers c ON c.id = o.customer_id
WHERE o.status = 'shipped';
-- Read bottom-up: Seq Scan (bad on big filtered tables) vs Index Scan,
-- Hash Join vs Nested Loop, and rows estimated vs actual (big skew = stale stats).
```

---

## Q&A

### Basic

**Q: What is the difference between `WHERE` and `HAVING`?**
`WHERE` filters individual rows *before* grouping/aggregation (logical step 3); it cannot reference aggregate functions. `HAVING` filters *groups after* aggregation (step 5) and can use aggregates like `HAVING COUNT(*) > 5`. Rule of thumb: filter raw rows with `WHERE`, filter aggregated results with `HAVING`. Putting a non-aggregate condition in `HAVING` still works but is less efficient because it filters later.

**Q: `UNION` vs `UNION ALL`?**
`UNION` combines two result sets and **removes duplicates**, which requires a sort/hash dedup pass (extra cost). `UNION ALL` **keeps all rows** including duplicates and is faster because there's no dedup. In data engineering default to `UNION ALL` unless you genuinely need distinct rows — it's cheaper and preserves counts.

**Q: What does a `LEFT JOIN` return?**
All rows from the left table, plus matching columns from the right table; where there's no match, right-side columns are NULL. It's the enrichment workhorse: keep every fact row, attach a dimension if it exists. Watch out — if the right side has multiple matches per key, the left row **fans out** (duplicates), which silently inflates aggregates.

**Q: What is `COALESCE`?**
`COALESCE(a, b, c, ...)` returns the first non-NULL argument. Common uses: default values (`COALESCE(discount, 0)`), fallback columns, and guarding division combined with `NULLIF`: `revenue / NULLIF(orders, 0)` returns NULL instead of a divide-by-zero error.

**Q: What is a primary key vs a unique key vs an index?**
A primary key uniquely identifies a row and implies NOT NULL + uniqueness (one per table). A unique key enforces uniqueness but allows a NULL (dialect-dependent). An index is a physical structure that speeds lookups; PK/unique constraints are usually *backed by* an index, but you can create indexes purely for performance without any constraint.

### Intermediate

**Q: Explain `ROW_NUMBER` vs `RANK` vs `DENSE_RANK`.**
All assign ordering within a partition. `ROW_NUMBER` gives a strictly unique sequence (1,2,3,4) even for ties — ties are broken arbitrarily unless the `ORDER BY` is deterministic. `RANK` gives the same rank to ties then **skips** (1,2,2,4). `DENSE_RANK` gives ties the same rank but **no gaps** (1,2,2,3). Use `ROW_NUMBER` for deduplication (pick exactly one), `RANK`/`DENSE_RANK` for leaderboards where ties should share a position.

**Q: What is the difference between `ROWS` and `RANGE` in a window frame?**
`ROWS` counts a fixed number of *physical* rows relative to the current row. `RANGE` operates on *logical value ranges* and treats all rows sharing the current `ORDER BY` value as peers, including them together. With duplicate ordering keys (e.g. two orders on the same date), `RANGE` will lump both into the same frame boundary while `ROWS` won't. The **default frame** with `ORDER BY` and no explicit frame is `RANGE UNBOUNDED PRECEDING`, a common source of wrong running totals — always specify `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` for a true row-wise cumulative sum.

**Q: Why prefer `NOT EXISTS` over `NOT IN`?**
If the subquery inside `NOT IN` returns even one NULL, the whole predicate evaluates to NULL (never true) due to three-valued logic, so you get **zero rows** — a silent, hard-to-spot bug. `NOT EXISTS` handles NULLs correctly (a non-match is a non-match) and typically optimizes to an efficient anti-join. `NOT EXISTS` is the safe default for anti-joins.

**Q: What is a correlated subquery and what's its cost?**
A subquery that references a column from the outer query, so conceptually it re-executes for each outer row. Example: `SELECT ... WHERE salary > (SELECT AVG(salary) FROM emp e2 WHERE e2.dept = e1.dept)`. It's expressive but can be O(n×m). Modern optimizers frequently rewrite `EXISTS`/`IN`/aggregate correlated subqueries into joins, but complex ones may not — rewriting as an explicit join or window function is often faster and clearer.

**Q: How do you write a deduplication query?**
Assign `ROW_NUMBER() OVER (PARTITION BY <natural key> ORDER BY <recency tiebreaker>)` and keep `rn = 1`. In Snowflake/BigQuery/Databricks use `QUALIFY ROW_NUMBER() OVER (...) = 1` to avoid a wrapping subquery; in Postgres wrap in a CTE and filter. The `ORDER BY` must be deterministic (e.g. `loaded_at DESC, id DESC`) so you keep a well-defined "winner."

**Q: What does `GROUP BY ROLLUP` do?**
It produces hierarchical subtotals in a single query. `ROLLUP(region, product)` yields groupings `(region,product)`, then `(region)` subtotals, then `()` the grand total. The subtotal rows have NULL in the rolled-up columns; use `GROUPING(col)` (returns 1 for a rollup-generated NULL) to distinguish a subtotal from a genuine NULL and to label rows like 'All Regions.'

### Advanced

**Q: Solve the gaps-and-islands problem.**
Islands = consecutive runs; gaps = the breaks between them. Core trick: for consecutive integers/dates, `value − ROW_NUMBER() OVER (ORDER BY value)` is **constant** within a run because both increase in lockstep; a gap shifts the difference. Group by that constant to collapse each island, then `MIN`/`MAX` for its bounds and `COUNT(*)` for length. For non-integer sequences, use `LAG` to detect boundaries and a cumulative `SUM` of the boundary flag as the group id.

**Q: How do you read an `EXPLAIN` plan and spot problems?**
Read the tree bottom-up (leaves execute first). Red flags: **Seq Scan** on a large table with a selective filter (missing/unused index); **Nested Loop** over two large tables (should be hash join); a big gap between **estimated vs actual rows** (stale statistics — run `ANALYZE`); high **buffers/IO** or spills to disk (undersized work_mem / memory); and a filter applied *after* a join instead of pushed down. `EXPLAIN ANALYZE` adds real timings so you see where wall-clock actually goes.

**Q: How do composite indexes and the leftmost-prefix rule work?**
A composite index on `(a, b, c)` is sorted by `a`, then `b`, then `c`. It can serve queries filtering on a leftmost prefix: `a`, `a,b`, or `a,b,c` — and provides ordering for those. It generally **cannot** be used efficiently for `WHERE b = ...` alone (b isn't the leading column). So order composite index columns by (1) equality-filter columns first, (2) then the range/sort column. A range predicate on an early column stops the index from using later columns for further seeking.

**Q: When would a CTE hurt performance?**
In engines that **materialize** CTEs (Postgres < 12, or with the `MATERIALIZED` keyword), the CTE is computed once into a temp result and the optimizer **cannot push predicates into it** — so `WITH big AS (SELECT * FROM huge) SELECT * FROM big WHERE id = 5` may scan the whole table. Modern warehouses and Postgres 12+ inline CTEs by default, avoiding this. Also, recursive CTEs without a termination guard can run away; always bound them.

**Q: Explain the join algorithms an optimizer chooses between.**
**Hash join**: builds an in-memory hash table on the smaller ("build") side then probes with the larger side — the go-to for large equi-joins, cost dominated by build memory. **Merge join**: requires both inputs sorted on the join key, then merges in a single pass — cheap when data is already sorted (indexes/clustering) but pays a sort otherwise. **Nested-loop join**: for each outer row, look up matches in the inner — excellent for a small outer set with an index on the inner key, disastrous (O(n×m)) on two large unindexed tables. The optimizer picks based on table sizes, available indexes, sort orders, and memory.

**Q: How does query cost/optimization differ in Snowflake/BigQuery vs Postgres?**
Postgres is a row-store OLTP engine: performance hinges on **indexes**, buffer cache, and `work_mem`. Snowflake/BigQuery are columnar MPP: no user indexes — performance and *cost* hinge on **pruning** (scanning fewer micro-partitions/blocks via partitioning + clustering), **column pruning** (select only needed columns — `SELECT *` on wide tables is expensive), and **avoiding data spills** by right-sizing the warehouse. In BigQuery you're billed by **bytes scanned**, so partition filters and clustering directly cut cost; in Snowflake you pay for **warehouse time**, so reducing spill and skew matters.

**Q: What is data skew in a distributed SQL join and how do you fix it?**
When a join/group key is unevenly distributed (e.g. 40% of rows have `customer_id = 'GUEST'` or NULL), one partition/reducer gets a hotspot and stragglers dominate runtime. Fixes: **salting** the hot key (append a random 0..N suffix to spread it, then aggregate in two stages), filtering/handling NULL keys separately, broadcasting the small side, or pre-aggregating. This is central to Spark SQL and any MPP warehouse.

### Scenario-based

**Q: A daily aggregate table is producing duplicate rows after a pipeline re-run. How do you diagnose and fix it in SQL?**
First confirm the grain: `SELECT key_cols, COUNT(*) FROM t GROUP BY key_cols HAVING COUNT(*) > 1`. Duplicates usually come from a non-idempotent load (appending instead of merging) or a fan-out join where a dimension has multiple rows per key. Fix the *query* with `ROW_NUMBER()/QUALIFY` dedup keeping the latest `loaded_at`, and fix the *pipeline* to be idempotent using `MERGE` (upsert on the natural key) or delete-insert per partition so re-runs are safe. Add a dbt `unique` test on the grain to catch regressions.

**Q: Sessionize a clickstream: group events into sessions where a gap > 30 min starts a new session.**
Order events per user by timestamp, use `LAG` to get the previous event time, flag a new session when `event_ts - prev_ts > interval '30 min'` (or the user's first event), then take a running `SUM` of that flag as the session id: `SUM(new_session_flag) OVER (PARTITION BY user_id ORDER BY event_ts)`. This is a gaps-and-islands variant. Then aggregate per `(user_id, session_id)` for session length, page count, etc. Runs identically in Postgres, Snowflake, and Spark SQL.

**Q: You need year-over-year growth per product per month for a dashboard. How?**
Aggregate to monthly grain, then use `LAG(revenue, 12) OVER (PARTITION BY product ORDER BY month)` to fetch the same month last year and compute `(this − last) / NULLIF(last, 0)`. Join to a **date spine** first so months with zero sales still appear (otherwise `LAG(…,12)` skips missing months and misaligns). Guard the denominator with `NULLIF` to avoid divide-by-zero when last year was zero/absent.

**Q: A query joining a 2B-row fact to a dimension is slow and expensive in BigQuery. What do you check?**
Confirm the fact table is **partitioned** (usually by date) and the query has a partition filter so it prunes to relevant days — unpartitioned scans read (and bill for) the whole table. Add **clustering** on the common filter/join columns. Replace `SELECT *` with only needed columns (columnar = you pay per column scanned). Check for a fan-out from the join grain, pre-aggregate the fact before joining if possible, and look at the query's **bytes-shuffled**/slot time in the execution details to find skew. In Snowflake the analog is clustering keys + right-sized warehouse to avoid spilling.

---

## Real-World Scenarios

### 1. dbt incremental model with idempotent dedup (Snowflake)

**Problem.** Kafka lands raw order events into Snowflake via Snowpipe; the same event can arrive multiple times (at-least-once delivery), and the dbt incremental model must be re-runnable without creating duplicates.

**Solution.** Use an incremental model that dedups on the natural key keeping the latest ingestion, and `MERGE` on that key:

```sql
{{ config(materialized='incremental', unique_key='order_id',
          incremental_strategy='merge') }}
WITH src AS (
  SELECT *
  FROM {{ source('raw','order_events') }}
  {% if is_incremental() %}
    WHERE loaded_at > (SELECT MAX(loaded_at) FROM {{ this }})
  {% endif %}
)
SELECT * EXCLUDE(rn) FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY loaded_at DESC) rn
  FROM src
) WHERE rn = 1
```
Airflow triggers `dbt run`; a dbt `unique` test on `order_id` fails the run if dedup breaks. **Stack:** Kafka, Snowpipe, Snowflake, dbt, Airflow.

### 2. Slowly Changing Dimension Type 2 in the warehouse

**Problem.** Track history of customer attributes (address, tier) so analytics can query "what was the tier *at the time* of each order."

**Solution.** Maintain `valid_from`, `valid_to`, `is_current`. On a change, close the old row (`valid_to = now, is_current = false`) and insert a new current row. Point-in-time join uses a range predicate:

```sql
SELECT o.order_id, o.order_ts, c.tier
FROM orders o
JOIN dim_customer c
  ON c.customer_id = o.customer_id
 AND o.order_ts >= c.valid_from
 AND o.order_ts <  COALESCE(c.valid_to, TIMESTAMP '9999-12-31');
```
Detect changes with `LAG`/hash-of-columns; implement the upsert with `MERGE`. **Stack:** Snowflake/BigQuery, dbt snapshots, Airflow.

### 3. Funnel & sessionization on clickstream (Spark SQL over the lakehouse)

**Problem.** Compute session-level metrics and a signup funnel from billions of raw events in Delta/Iceberg.

**Solution.** Sessionize with the gap-flag + running-sum pattern, then rank funnel steps per session with window functions. Because events are huge and skewed by bot traffic, filter bot user-ids and salt the hot keys before the shuffle:

```sql
WITH s AS (
  SELECT user_id, event_ts, page,
         SUM(CASE WHEN event_ts - LAG(event_ts) OVER w
                       > INTERVAL 30 MINUTES OR LAG(event_ts) OVER w IS NULL
                  THEN 1 ELSE 0 END)
             OVER w AS session_id
  FROM events
  WHERE user_id NOT IN (SELECT id FROM bots)
  WINDOW w AS (PARTITION BY user_id ORDER BY event_ts)
)
SELECT user_id, session_id, MIN(event_ts) sess_start,
       COUNT(*) events, MAX(event_ts) - MIN(event_ts) duration
FROM s GROUP BY user_id, session_id;
```
**Stack:** Kafka → Delta Lake, Spark SQL / Databricks, Airflow.

### 4. Cross-warehouse reconciliation (FULL OUTER anti-diff)

**Problem.** After migrating a table from Postgres to BigQuery, validate that both hold identical data.

**Solution.** Compute a row hash per side, `FULL OUTER JOIN` on the key, and surface any mismatches — rows only in one side, or hash differences:

```sql
SELECT COALESCE(a.id, b.id) AS id,
       CASE WHEN b.id IS NULL THEN 'missing_in_bq'
            WHEN a.id IS NULL THEN 'missing_in_pg'
            WHEN a.row_hash <> b.row_hash THEN 'value_diff' END AS issue
FROM pg_snapshot a
FULL OUTER JOIN bq_snapshot b ON a.id = b.id
WHERE a.id IS NULL OR b.id IS NULL OR a.row_hash <> b.row_hash;
```
Zero rows = reconciled. **Stack:** Postgres, BigQuery, Airflow/Dagster, Great Expectations.

---

## Cheat Sheet

**Logical order:** FROM → ON → WHERE → GROUP BY → HAVING → SELECT → DISTINCT → ORDER BY → LIMIT. (Window funcs run at SELECT — not usable in WHERE.)

**Joins:** semi = `WHERE EXISTS`; anti = `WHERE NOT EXISTS` (avoid `NOT IN` with NULLs). LEFT JOIN + multi-match right = fan-out → inflated aggregates.

**Window skeleton:** `func() OVER (PARTITION BY p ORDER BY o ROWS BETWEEN … AND …)`.
- Running total: `SUM(x) OVER (ORDER BY d ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`
- Moving avg (7): `AVG(x) OVER (ORDER BY d ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)`
- Prev/next: `LAG(x)` / `LEAD(x)`
- **Always specify `ROWS`** — default `RANGE` breaks running totals on duplicate keys.

**Ranking:** `ROW_NUMBER` (unique, dedup) · `RANK` (gaps) · `DENSE_RANK` (no gaps).

**Dedup:** `QUALIFY ROW_NUMBER() OVER (PARTITION BY key ORDER BY loaded_at DESC)=1` (SF/BQ/Databricks); CTE + `rn=1` (Postgres).

**Top-N per group:** `DENSE_RANK() OVER (PARTITION BY g ORDER BY m DESC) <= N`.

**Gaps-and-islands:** group by `value − ROW_NUMBER() OVER (ORDER BY value)`.

**Sessionize:** `SUM(new_session_flag) OVER (PARTITION BY user ORDER BY ts)` where flag = gap > threshold.

**NULLs:** `NULL = NULL → NULL`; use `IS NULL`. `COALESCE(a,b)`; divide-by-zero guard `x/NULLIF(y,0)`. Aggregates skip NULLs.

**Aggregation:** `WHERE` before, `HAVING` after. `ROLLUP` = subtotals, `CUBE` = all combos, `GROUPING SETS` = pick combos. `GROUPING(col)=1` marks subtotal rows.

**Set ops:** `UNION ALL` (fast, keeps dups) vs `UNION` (dedup). `INTERSECT`, `EXCEPT`/`MINUS`.

**Pivot (portable):** `SUM(CASE WHEN k='v' THEN x END)`.

**Optimization:** `EXPLAIN ANALYZE`; watch Seq Scan on filtered big tables, Nested Loop on big tables, estimate-vs-actual row skew (`ANALYZE`), spills. Composite index = leftmost-prefix rule; equality cols first, range col last.

**Dialect quick-diffs:**
| Feature | Postgres | Snowflake | BigQuery | Spark SQL |
|---|---|---|---|---|
| Dedup/filter window | subquery | `QUALIFY` | `QUALIFY` | `QUALIFY` (3.4+) |
| Drop cols from `*` | — | `SELECT * EXCLUDE` | `SELECT * EXCEPT` | — |
| Date diff | `age()`/`-` | `DATEDIFF` | `DATE_DIFF` | `datediff` |
| Perf lever | indexes | clustering + WH size | partition + cluster (bytes billed) | partitioning + broadcast/salt |
| Arrays/structs | JSONB/arrays | VARIANT | nested/`UNNEST` | `explode` |
