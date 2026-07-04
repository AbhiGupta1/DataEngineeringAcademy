# Data Modeling (Dimensional / Kimball) — Complete Study Guide

## Overview

**Data modeling** is the discipline of structuring data so it is correct, understandable, and fast to query. For analytics, the dominant approach is **dimensional modeling**, formalized by **Ralph Kimball**: shape data into **facts** (business measurements) and **dimensions** (descriptive context), arranged as a **star schema**.

**The problem it solves.** Operational (OLTP) databases are normalized to make writes safe and fast, but that same shape makes analytics painful — a single business question can require a dozen joins, and cryptic codes make the data unreadable to analysts. Dimensional modeling reshapes normalized transactional data into a small number of intuitive, denormalized structures optimized for the *read* patterns of analytics: filter, group, aggregate.

**Where it sits in a modern data platform.** Raw data lands in a lake/warehouse (bronze), gets cleaned and conformed (silver), and is served to BI as dimensional models or wide tables (gold). In the modern ELT stack, tools like **dbt** build these dimensional marts as tested, version-controlled SQL on top of **Snowflake / BigQuery / Databricks**. The Kimball concepts are unchanged since the 1990s; the tooling has modernized around them.

**When to use.**
- BI / reporting / dashboards where humans slice metrics by many attributes.
- Any warehouse serving analysts and BI tools (Looker, Power BI, Tableau) — they assume star schemas.
- When you need consistent, reusable, governed definitions of business entities across teams.

**When to avoid / adapt.**
- Pure OLTP application backends — stay normalized (3NF).
- Highly volatile, multi-source integration with strict audit needs — consider **Data Vault 2.0** as the integration layer, with a Kimball consumption layer on top.
- Single high-traffic dashboards on columnar engines — a flattened **One Big Table (OBT)** may serve faster than a live star.

---

## Core Concepts

### OLTP vs OLAP

| Aspect | OLTP (Transactional) | OLAP (Analytical) |
|---|---|---|
| Purpose | Run the business | Describe / analyze the business |
| Workload | Many small reads/writes | Few large scans + aggregations |
| Schema | Normalized (3NF) | Denormalized (star / OBT) |
| Storage | Row-oriented | Column-oriented |
| Optimized for | Write safety, point lookups | Read throughput, aggregation |
| Example | Postgres backing an app | Snowflake, BigQuery, Databricks |

### Normalization vs Denormalization

**Normalization** stores each fact once to prevent update anomalies.

- **1NF** — atomic values, no repeating groups, a primary key exists.
- **2NF** — 1NF + no partial dependency on part of a composite key.
- **3NF** — 2NF + no transitive dependency: non-key columns depend on *the key, the whole key, and nothing but the key*.

**Denormalization** deliberately reintroduces redundancy (pre-joined, wider tables) to eliminate join cost at read time. It's the basis of dimensional modeling: dimensions are denormalized, and in the columnar era OBT takes it further.

### Star vs Snowflake Schema

| | Star | Snowflake |
|---|---|---|
| Dimensions | Denormalized (flat) | Normalized into sub-tables |
| Joins per query | Few (1 hop to each dim) | More (multi-hop) |
| Redundancy | Higher (cheap — dims are small) | Lower |
| Query speed | Faster | Slower |
| BI-tool friendliness | Excellent | Weaker |
| Kimball default | **Yes** | Only with a concrete reason |

### Grain

The **grain** is the precise meaning of one fact row (e.g. "one row per product per receipt line"). **Declare it first** — before choosing dimensions or measures. Rules:

- Keep it **atomic** (finest): you can always roll up, never drill back down.
- Every measure must be true at the grain (mixing grains double-counts).
- Never mix grains in one fact table.

### Fact Table Types

| Type | One row per… | Behavior | Additivity | Example |
|---|---|---|---|---|
| Transaction | Event | Insert-only | Additive | POS sale line |
| Periodic snapshot | Entity × period | Insert-only | Semi-additive | Daily account balance |
| Accumulating snapshot | Process instance | **Updated** as milestones complete | Mixed | Order lifecycle |
| Factless | Event / condition | Insert-only | Count only | Attendance, promotions |

**Measure additivity:** *Additive* (sum across all dims — sales amount), *semi-additive* (sum across all but time — balances), *non-additive* (ratios/percentages — never sum; store components).

### Dimensions

Wide, denormalized tables of descriptive attributes used to **filter, group, and label** ("revenue *by* region *by* month"). Use verbose human-readable values, flat roll-up hierarchies (day→month→quarter→year), a **surrogate key** as PK, and keep the natural key as an attribute.

### Surrogate vs Natural Keys

A **natural key** comes from the source (customer_id, SKU). A **surrogate key** is a meaningless warehouse-generated integer. Use surrogates because they: decouple from source key changes/reuse, are **required for SCD Type 2** (many versioned rows per entity), join faster/narrower, and support a special "Unknown" (`-1`) row for late/missing dimensions.

### Slowly Changing Dimensions (SCD)

| Type | Strategy | History |
|---|---|---|
| 0 | Never change (retain original) | None (immutable) |
| 1 | Overwrite | None |
| 2 | New row + surrogate key + effective/end dates + is_current | **Full** |
| 3 | Add a "previous_value" column | One prior value |
| 4 | Current in main dim, history in separate table | Full (split) |
| 6 | Hybrid 1+2+3: Type-2 rows + Type-1 current column | Full + as-is |

### Conformed Dimensions & the Bus Matrix

A **conformed dimension** is one dimension (same keys, same labels) shared across multiple fact tables, enabling **drill-across** (combining metrics from different processes). The **Kimball Bus Matrix** plans this: rows = business processes (facts), columns = conformed dimensions, cells = applicability. It's the enterprise-DW blueprint and delivery roadmap.

### Special Dimensions

- **Degenerate** — a lone attribute (order_number) in the fact itself, no dimension table.
- **Junk** — a small table bundling several low-cardinality flags/codes.
- **Role-playing** — one physical dim (dim_date) referenced multiple times (order_date, ship_date), via views/aliases.
- **Bridge** — resolves many-to-many between fact and dim, often with an allocation weighting factor.

### Kimball vs Inmon vs Data Vault 2.0

| | Kimball | Inmon | Data Vault 2.0 |
|---|---|---|---|
| Direction | Bottom-up | Top-down | Modular / agile |
| Core structure | Dimensional stars | Normalized 3NF EDW | Hubs / Links / Satellites |
| Integration via | Conformed dims / Bus Matrix | Central EDW | Business keys (hubs) |
| Strength | Fast value, analyst-friendly | Single source of truth | Auditable, absorbs source churn |
| Weakness | Less rigorous integration | Slow, upfront-heavy | Not query-friendly (needs a mart layer) |

### One Big Table (OBT)

Pre-join a fact with all its dimension attributes into one **wide** table. In **columnar** warehouses (Snowflake/BigQuery/Databricks) storage is cheap, joins are relatively costly, and engines only scan touched columns — so OBT maximizes read speed and simplicity. Cost: storage bloat, lost SCD flexibility, scattered logic. Pattern: **star for modeling, OBT for serving**.

---

## Architecture

```text
        OLTP sources (Postgres / apps / SaaS / CDC)
                        |
              [ Extract / Load — EL ]
                        v
   ┌─────────────────────────────────────────────┐
   │  Lake / Warehouse (Snowflake, BigQuery, DBX) │
   │                                              │
   │  Bronze (raw)  →  Silver (clean/conform)     │
   │                        |                     │
   │                  [ Transform — dbt ]         │
   │                        v                     │
   │  Gold: dimensional models                    │
   │                                              │
   │      dim_date                                │
   │         │                                    │
   │  dim_customer ── fact_sales ── dim_product   │
   │         │            │                       │
   │      dim_store   (degenerate: order_number)  │
   │                                              │
   │  ...conformed dims reused by fact_returns,   │
   │     fact_inventory, ... (Bus Matrix)         │
   │                        |                     │
   │              (optional) OBT serving marts    │
   └─────────────────────────────────────────────┘
                        |
              BI / Semantic layer
        (Looker, Power BI, Tableau, dbt metrics)
```

**How the pieces interact.** A fact row is written with the **surrogate keys** of the dimension versions current at the event. Analysts query the fact and join out to dimensions to filter/group. Conformed dimensions let multiple facts be combined (drill-across). SCD Type 2 preserves "as-was" history so a sale is forever tied to the customer's attributes at sale time. Orchestration (Airflow) triggers dbt runs; tests enforce grain and referential integrity.

---

## Hands-on / Code

### DDL — a star schema (Snowflake / ANSI SQL)

```sql
-- Conformed date dimension (Type 0 / static)
CREATE TABLE dim_date (
  date_key        INT PRIMARY KEY,        -- surrogate, e.g. 20260704
  full_date       DATE NOT NULL,
  day_of_week     VARCHAR(9),
  month_name      VARCHAR(9),
  quarter         SMALLINT,
  year            SMALLINT,
  is_weekend      BOOLEAN
);

-- Customer dimension as SCD Type 2
CREATE TABLE dim_customer (
  customer_sk     BIGINT IDENTITY PRIMARY KEY,   -- surrogate key
  customer_id     VARCHAR(20) NOT NULL,          -- natural key (repeats across versions)
  customer_name   VARCHAR(200),
  city            VARCHAR(100),
  segment         VARCHAR(50),
  effective_date  DATE NOT NULL,
  end_date        DATE NOT NULL DEFAULT DATE '9999-12-31',
  is_current      BOOLEAN NOT NULL DEFAULT TRUE
);

-- Product dimension (Type 1)
CREATE TABLE dim_product (
  product_sk      BIGINT IDENTITY PRIMARY KEY,
  sku             VARCHAR(40) NOT NULL,
  product_name    VARCHAR(200),
  category        VARCHAR(80),
  brand           VARCHAR(80)
);

-- Transaction-grain fact: one row per order line
CREATE TABLE fact_sales (
  sale_sk         BIGINT IDENTITY PRIMARY KEY,
  date_key        INT      NOT NULL REFERENCES dim_date(date_key),
  customer_sk     BIGINT   NOT NULL REFERENCES dim_customer(customer_sk),
  product_sk      BIGINT   NOT NULL REFERENCES dim_product(product_sk),
  order_number    VARCHAR(30) NOT NULL,          -- degenerate dimension
  quantity        INT,
  extended_price  NUMERIC(12,2),                 -- additive
  discount_amt    NUMERIC(12,2)                  -- additive
);
```

### SCD Type 2 with a MERGE (close old row, insert new version)

```sql
-- Step 1: close out rows whose tracked attributes changed
MERGE INTO dim_customer tgt
USING stg_customer src
  ON  tgt.customer_id = src.customer_id
  AND tgt.is_current  = TRUE
WHEN MATCHED
     AND (tgt.city <> src.city OR tgt.segment <> src.segment)
THEN UPDATE SET
     tgt.end_date   = CURRENT_DATE,
     tgt.is_current = FALSE;

-- Step 2: insert new current versions for new + changed keys
INSERT INTO dim_customer
  (customer_id, customer_name, city, segment, effective_date, end_date, is_current)
SELECT s.customer_id, s.customer_name, s.city, s.segment,
       CURRENT_DATE, DATE '9999-12-31', TRUE
FROM   stg_customer s
LEFT JOIN dim_customer d
  ON  d.customer_id = s.customer_id AND d.is_current = TRUE
WHERE  d.customer_id IS NULL                                    -- brand-new customer
   OR (d.city <> s.city OR d.segment <> s.segment);             -- changed customer
```

### SCD Type 1 (overwrite) MERGE

```sql
MERGE INTO dim_product tgt
USING stg_product src
  ON tgt.sku = src.sku
WHEN MATCHED THEN UPDATE SET
     tgt.product_name = src.product_name,
     tgt.category     = src.category,
     tgt.brand        = src.brand
WHEN NOT MATCHED THEN INSERT (sku, product_name, category, brand)
     VALUES (src.sku, src.product_name, src.category, src.brand);
```

### Joining a fact to the correct SCD Type 2 version (ETL lookup)

```sql
-- Assign the customer surrogate key that was CURRENT at the order date
SELECT s.order_number, s.order_date, s.qty, s.price,
       d.customer_sk
FROM   staging_orders s
JOIN   dim_customer   d
  ON   d.customer_id = s.customer_id
 AND   s.order_date BETWEEN d.effective_date AND d.end_date;  -- as-was join
```

### dbt snapshot (SCD Type 2 the modern way)

```sql
{% snapshot dim_customer_snapshot %}
{{ config(
     target_schema='snapshots',
     unique_key='customer_id',
     strategy='check',
     check_cols=['city', 'segment']
) }}
SELECT customer_id, customer_name, city, segment
FROM {{ source('crm', 'customers') }}
{% endsnapshot %}
```

### Analytical query over the star

```sql
SELECT dp.category,
       dd.year,
       dd.month_name,
       SUM(fs.extended_price - fs.discount_amt) AS net_revenue,
       SUM(fs.quantity)                          AS units
FROM   fact_sales   fs
JOIN   dim_product  dp ON dp.product_sk  = fs.product_sk
JOIN   dim_date     dd ON dd.date_key    = fs.date_key
JOIN   dim_customer dc ON dc.customer_sk = fs.customer_sk
WHERE  dc.segment = 'Enterprise'
GROUP BY dp.category, dd.year, dd.month_name;
```

---

## Q&A

### Basic

**Q: What is the difference between a fact and a dimension?**
A fact stores numeric **measurements** of a business event (sales amount, quantity) plus foreign keys; a dimension stores **descriptive context** used to filter and group (customer, product, date). Facts are tall and narrow (how much / how many); dimensions are short and wide (who / what / where / when).

**Q: What is a star schema and why is it popular?**
One central fact surrounded by denormalized dimensions, each joined by a single FK. Popular because it needs few joins (fast), is intuitive for analysts, and BI tools recognize the pattern automatically. It's the default output of Kimball dimensional modeling.

**Q: What does "grain" mean and why declare it first?**
The grain is what one fact row represents. Declare it first because dimensions and measures only make sense relative to it — mixing grains double-counts. Keep it atomic: you can aggregate up but never drill back down.

**Q: How do OLTP and OLAP models differ?**
OLTP is normalized (3NF) for safe, fast writes; it runs the business. OLAP is denormalized (star / OBT) for large analytical scans; it describes the business. Modeling reshapes OLTP data into query-friendly OLAP structures.

**Q: What are 1NF, 2NF, and 3NF?**
1NF: atomic values, no repeating groups, a key exists. 2NF: no partial dependency on part of a composite key. 3NF: no transitive dependency — non-key columns depend on nothing but the key.

### Intermediate

**Q: Explain the four fact table types.**
**Transaction** (one row per event, POS sale), **periodic snapshot** (one row per entity per period, daily balance), **accumulating snapshot** (one row per process, milestone dates updated over time), **factless** (no measures, records events/conditions like attendance or promotions).

**Q: What is additivity and why does it matter?**
It defines which dimensions a measure can be summed across. Additive (sales) sums across all; semi-additive (balances) sums across all but time; non-additive (ratios) can't be summed — store the numerator and denominator and recompute. Getting it wrong silently corrupts dashboards.

**Q: Walk through SCD Types 0–4.**
Type 0 never changes; Type 1 overwrites (no history); Type 2 adds a versioned row with effective/end dates + is_current (full history — the workhorse); Type 3 adds a "previous_value" column (one prior value); Type 4 keeps current in the main dim and history in a separate table.

**Q: What is SCD Type 6?**
A hybrid of 1+2+3 (they sum to 6): Type-2 versioned rows *plus* a Type-1 `current_<attr>` column on every version, so one query can report as-was (value at transaction time) or as-is (today's value) without re-joining.

**Q: What is a conformed dimension and why is it central to Kimball?**
A single dimension (same keys/labels) reused across multiple facts. It enables drill-across — combining metrics from different processes — turning isolated marts into an integrated warehouse. The Bus Matrix plans conformance.

**Q: Degenerate vs junk dimension?**
A degenerate dimension is a lone meaningful attribute (order_number) stored in the fact with no dimension table. A junk dimension is a small separate table bundling several unrelated low-cardinality flags/codes to keep the fact from sprouting many skinny FKs.

### Advanced

**Q: When would you snowflake a dimension?**
Rarely and deliberately: to isolate a large repetitive attribute set, reuse an independently-maintained sub/outrigger dimension, or meet a master-data requirement. Costs: extra joins, complex ETL, weaker BI-tool support. Kimball's default is flat.

**Q: How do bridge tables resolve many-to-many?**
Insert a bridge keyed by a group key between fact and dimension. It lists each group member, often with an **allocation/weighting factor** — multiply measures by the factor to allocate (totals reconcile) or use weight 1.0 per member for impact reporting (totals intentionally exceed).

**Q: Compare Kimball, Inmon, and Data Vault 2.0.**
Kimball (bottom-up) = dimensional stars integrated by conformed dims; fast, analyst-friendly. Inmon (top-down) = normalized 3NF EDW first, then marts; rigorous single source of truth. Data Vault 2.0 = Hubs/Links/Satellites; insert-only, auditable, absorbs source churn, but needs a dimensional presentation layer on top. Modern platforms combine Vault/3NF integration with Kimball consumption.

**Q: Why has OBT gained popularity and what are its downsides?**
Columnar engines scan only touched columns and make joins relatively costly, so a wide pre-joined table maximizes read speed and simplicity. Downsides: storage bloat, hard SCD history, scattered logic. Pattern: governed star as source of truth, OBT marts materialized for hot dashboards.

**Q: How do you handle late-arriving dimensions and facts?**
Late dimension: insert an inferred "Unknown" placeholder row with the natural key, join the fact, then Type-1 update it when real data lands. Late fact: join it to the dimension version current at the transaction's *historical* date (not today's), or you mis-attribute history.

**Q: How does dbt/ELT change practice?**
Transforms move inside the warehouse (ELT). dbt models layers as SQL (staging → intermediate → marts), generates surrogate keys via hashing macros, handles Type 2 via snapshots, and enforces grain/referential integrity with tests. The Kimball concepts are unchanged; the tooling is version-controlled, tested, reproducible.

### Scenario-based

**Q: Summing a "conversion_rate" column across regions gives nonsense — why and how to fix?**
It's a non-additive ratio; summing/averaging pre-computed ratios is wrong. Store the additive components (conversions, sessions) at fact grain and compute `SUM(conversions)/SUM(sessions)` at query/semantic-layer time.

**Q: A customer moves; some reports need the old address, others the new. Which SCD type?**
Type 2 (optionally Type 6). Type 2 links historical sales to the old address (as-was via the surrogate key current at sale time); adding a Type-1 `current_address` column (making it Type 6) also supports as-is reporting.

**Q: Track an order lifecycle (placed→picked→shipped→delivered) with durations. Model?**
An accumulating snapshot fact: one row per order with role-playing dim_date FKs for each milestone plus lag measures. Insert at placement, UPDATE in place as milestones complete. "Average time to ship" becomes a trivial aggregate.

**Q: A 6-dimension join on Snowflake is slow/expensive at scale. Options?**
Confirm join cost, then: build an OBT mart pre-joining the used attributes; add clustering keys on filter columns and materialized views for hot aggregates; keep the governed star as source of truth and treat OBT as a derived serving layer. Trade speed/simplicity against storage/refresh cost.

---

## Real-World Scenarios

### 1) Kimball star for retail sales — dbt on Snowflake

**Problem.** Normalized order data (orders, order_lines, customers, products) lands in Snowflake from a Postgres export. Analysts need fast "revenue by product by region by month" with correct historical customer attributes.

**Solution.** Grain = one row per order line. Build `dim_customer` as SCD Type 2 via a dbt snapshot; `dim_product` (Type 1) and `dim_date` as conformed dimensions; carry `order_number` as a degenerate dimension. `fact_sales` holds dim FKs plus additive measures, joined to the customer version current at `order_date`. dbt layers: staging → intermediate → dim_/fact_ marts (fact incremental on order_date). Tests: unique+not_null on surrogate keys, `relationships` from fact FKs to dims. Optionally materialize an OBT for the flagship dashboard.

**Stack:** Snowflake · dbt · Postgres · SQL

### 2) Streaming CDC into an SCD Type 2 dimension

**Problem.** Customer changes stream via Debezium → Kafka. Maintain `dim_customer` with full Type 2 history and keep fact joins pointing to the version current at each transaction, near-real-time.

**Solution.** Consume the CDC topic; per change, close the current row (`end_date`, `is_current=false`) and insert a new version (new surrogate key). Land in a Delta/Iceberg table via **MERGE** (upsert-capable). Facts look up the surrogate where `natural_key` matches and `event_ts BETWEEN effective_date AND end_date`. Use Spark Structured Streaming (or Flink) micro-batch MERGE; compare timestamps to handle out-of-order events.

**Stack:** Kafka · Debezium · Spark Structured Streaming · Delta Lake

### 3) Data Vault integration layer + Kimball consumption layer

**Problem.** A bank has 15 volatile source systems with overlapping customer data and strict auditability. Analysts still want simple stars.

**Solution.** Integration layer = Data Vault 2.0 (Hubs on business keys, Links for relationships, insert-only hashed Satellites for historized attributes) — auditable and resilient to source churn. Consumption layer = Kimball: conformed `dim_customer` (Type 2 derived from satellite history), `dim_account`, `dim_date`, and `fact_transaction` materialized off the Vault. Airflow orchestrates loads. Vault gives compliance/lineage; stars give analysts a friendly, performant model.

**Stack:** Data Vault 2.0 · Snowflake · Airflow · dbt

### 4) Star vs OBT — choosing a serving model on Databricks

**Problem.** An executive dashboard joins one fact to eight dimensions and misses its SLA at scale.

**Solution.** Profile to confirm join cost dominates. Keep the governed star (dim_/fact_ Delta tables) as source of truth. For the dashboard, materialize an **OBT**: one wide Delta table pre-joining the fact with only the attributes used, refreshed incrementally by dbt/Spark, Z-ordered on the primary filter (date). The dashboard scans one columnar table with zero joins, meeting the SLA. Storage grows modestly and SCD nuance freezes at build time — acceptable for a serving mart. Document it as derived/non-authoritative.

**Stack:** Databricks · Delta Lake · dbt · Spark SQL

---

## Cheat Sheet

**Kimball's 4 design steps:** (1) pick the business process → (2) declare the grain → (3) identify dimensions → (4) identify facts.

**Grain:** meaning of one fact row. Declare first. Keep atomic. Never mix grains.

**Fact types:** Transaction · Periodic snapshot · Accumulating snapshot (updated) · Factless.

**Additivity:** Additive (all dims) · Semi-additive (not time) · Non-additive (ratios — store components).

**SCD:** 0 immutable · 1 overwrite · 2 new versioned row (surrogate key + dates + is_current) · 3 prior-value column · 4 history table · 6 hybrid (1+2+3).

**Keys:** Surrogate = warehouse integer PK (needed for Type 2, faster joins, Unknown row). Natural = source key kept as attribute.

**Special dims:** Degenerate (attr in fact) · Junk (bundled flags) · Role-playing (one dim, many roles) · Bridge (M:N + allocation factor).

**Conformed dimension:** shared same-keys/labels dim → drill-across. **Bus Matrix:** processes × conformed dims.

**Star vs Snowflake:** Star = flat dims, fewer joins (default). Snowflake = normalized dims, more joins (rare).

**Methodologies:** Kimball (bottom-up stars) · Inmon (top-down 3NF EDW) · Data Vault 2.0 (Hubs/Links/Satellites, then a mart layer).

**OBT:** pre-joined wide table for columnar serving — fast & simple, but storage-heavy and SCD-poor. *Star to model, OBT to serve.*

**SCD Type 2 MERGE:** close current row (set end_date + is_current=false) → insert new version. Facts join on `txn_date BETWEEN effective_date AND end_date`.

**dbt:** staging → intermediate → marts; snapshots for Type 2; `generate_surrogate_key`; tests (unique, not_null, relationships) enforce grain & integrity.
