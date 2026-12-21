---
exam_sections: [9]
priority: 3
status: complete
tags: [databricks, de-pro, data-modeling, metric-views, materialized-views, iceberg, star-schema]
---

# Data Modeling & Metric Views

## Universal Rules (Memorize First)

1. **Match Table Layout to Grain & Access Pattern:** Default to **Liquid Clustering** on join/filter keys (1–4 cols) + compaction (`OPTIMIZE` / Predictive Optimization) for balanced file sizes. Avoid fine-grained Hive partitioning on small/medium tables.
2. **Managed Iceberg Layout Rules:** Pipeline-managed Iceberg tables require **Liquid Clustering** (Hive `partition_cols` unsupported); require **Iceberg v3+** for `VARIANT` and native change tracking.
3. **Metric Views = One Authoritative KPI; Materialized Views = Speed:** Use **Unity Catalog Metric Views** (`CREATE VIEW ... WITH METRICS LANGUAGE YAML`) to eliminate conflicting SQL definitions across BI dashboards/Genie, and enable `materialization` (or Gold Materialized Views) for pre-computed serving speed.
4. **Metric View Query Rule:** **`SELECT *` fails.** You must explicitly list dimensions/fields and wrap **every** measure in **`MEASURE(measure_name)`**.
5. **Metric View + ABAC Security Rule:** You **cannot materialize** a Metric View if *any* underlying source table has row filters, column masks, or ABAC policies. Apply ABAC on underlying source tables — never directly on a Metric View.

---

## Tier 1: Must Know

### Decision Matrix: Gold Analytical Layer Picker

| Analytical Object | Metric Consistency / Governance | Query Latency | Storage & Refresh Cost | ABAC / Row Filter / Mask Compatibility | Best Exam Use Case |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Standard SQL View** | Medium (re-usable SQL, no semantic measures) | Slow (recomputes joins/aggs on every query) | Zero storage / zero refresh | Supported on base tables | Lightweight filtering, dynamic views, small datasets |
| **Materialized View (MV)** | Medium (fixed pre-computed grain) | **Fast** (pre-aggregated table) | Storage + Serverless incremental refresh | Cannot always incrementally refresh w/ complex policies | Fixed-grain Gold tables & dashboard acceleration (see [[01 - Lakeflow Declarative Pipelines]]) |
| **UC Metric View** *(no materialization)* | **Highest** (single YAML KPI definition for BI, SQL, Genie) | Moderate-Slow (queries base tables dynamically) | Zero storage / zero refresh | Base tables can have ABAC/row filters/masks | Single source of truth for KPIs when base tables use row filters/masks |
| **UC Metric View + `materialization`** | **Highest** (YAML KPIs + aggregate-aware query rewrite) | **Fast** (managed Lakeflow MVs behind the scenes) | Storage + scheduled refresh | **`[ERROR]`** if any base table uses row filters, masks, or ABAC | Consistent enterprise KPIs **and** fast BI dashboards (no base-table masks) |

### Core Exam Traps

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Metric View Query Syntax** | Running `SELECT * FROM sales_mv` or omitting `MEASURE()` | Explicitly list dimensions and wrap every measure in **`MEASURE(metric_name)`** | **`[ERROR]`** — `SELECT *` and bare measure references are forbidden when querying UC Metric Views. |
| **Metric View Measure Expressions** | Referencing a derived field by name inside a `measure` (including `FILTER (WHERE ...)`) | Inline the underlying source column expression directly inside the measure YAML | **`[ERROR]`** — Measure expressions cannot reference derived fields by name. |
| **Metric View Join Restrictions** | Source/dim tables contain `ARRAY`/`MAP` along join path, invalid `cardinality` YAML, or unverified `rely` | Flatten `ARRAY`/`MAP` before joining; use `cardinality: many_to_one` *(default)* or `one_to_many` with `on:` or `using:`; set `rely: at_most_one_match: true` only when uniqueness is guaranteed | **`[ERROR]`** *(plan/YAML validation)* — `ARRAY`/`MAP` columns in join paths or invalid `cardinality` strings fail (joins execute as **`LEFT OUTER JOIN`** by default). **`[SILENT BUG]`** *(fan-out / wrong totals)* — `rely: at_most_one_match: true` is **not validated at runtime**; duplicate dimension keys silently distort totals! |
| **Metric View Materialization & ABAC** | Enabling `materialization` over masked/ABAC source tables or parameterized views, or attaching ABAC directly to a Metric View | Remove `materialization` if base tables carry masks/ABAC or the view defines runtime `parameters`; always attach ABAC policies to **underlying source tables** | **`[ERROR]`** *(DDL/refresh failure)* — Materializing a Metric View fails if any source table uses row filters, column masks, or ABAC, **or if the Metric View defines runtime `parameters`**. ABAC cannot target a Metric View object directly. **Permissions nuance:** Callers need `SELECT` on the Metric View only (base-table access uses **owner's** privileges, while base-table row filters/masks/ABAC evaluate against the **querying user**!). |
| **Star Schema Layout & Compaction** | Partitioning a 200 GB fact table by high-cardinality `customer_id` or `hour` | Use **Liquid Clustering** (`CLUSTER BY (order_date, customer_id)`) + Predictive Optimization compaction | **`[SUBOPTIMAL: Tiny Files / Full Scan]`** — High-cardinality partitioning creates millions of small files and metadata bottlenecks. |
| **Fan-Out / Double-Counting** | Joining 1-to-many fact-to-line-item tables *before* summing order-level totals | Aggregate to each table's grain before joining, or define measures at exact grain in a Star Schema / Metric View | **`[SILENT BUG]`** *(inflated KPIs)* — Multiplicative join fan-out silently inflates `SUM(order_total)` and `COUNT(*)`! |

> [!info]- Deep Dive: Metric View Dual-Identity Security & Why ABAC/Masks Block Materialization
> - **Dual-Identity Evaluation (Unmaterialized):** When an analyst queries an unmaterialized Metric View, Databricks uses a split identity model: **object-level `SELECT`** on base tables executes under the **Metric View owner's** privileges (analysts only need `SELECT` on the Metric View), while any **Row Filters, Column Masks, or ABAC policies** on base tables execute dynamically against the **querying analyst's** identity.
> - **Why Materialization Rejects Policies:** Enabling `materialization:` instructs Lakeflow Pipelines to pre-compute shared physical Materialized Views under a single pipeline identity. Allowing that over masked/filtered source tables would bake *one principal's* visibility into shared Parquet files — so Unity Catalog strictly throws **`[ERROR]`**.
> - **Aggregate-Aware Query Rewriting (`mode: relaxed`):** When a dashboard queries `GROUP BY order_year`, Databricks transparently routes it to a finer materialized view grouped by `(order_year, market_segment)` and rolls up the pre-computed sums — avoiding full scans of the base fact table.

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Declarative PK / FK (`NOT ENFORCED` + `RELY`)** | Assuming UC `PRIMARY KEY` blocks duplicate inserts, or adding `RELY` on dirty keys | Validate uniqueness in ETL/expectations **before** declaring `PRIMARY KEY (...) NOT ENFORCED RELY` (default when omitted: `NORELY`) | **`[SILENT BUG]`** *(corrupt totals)* — UC PK/FK constraints are **informational only** (never enforced on writes!). Default `NORELY` skips join elimination; adding **`RELY`** when duplicates actually exist causes silent wrong optimizer join-elimination results. |
| **Metric View `materialization` Engine** | Manually maintaining duplicate Gold MV tables alongside a Metric View, or mixing `partition_by` + `cluster_by` | Configure top-level `materialization:` (`schedule`, `mode`, `materialized_views`) inside the Metric View YAML (`cluster_by: { cols: [...] }` or `{ auto: true }`) | **`[SUBOPTIMAL: Ops]`** — Automated Lakeflow pipelines refresh the underlying MVs and rewrite SQL queries transparently via **aggregate-aware query rewriting**. **`[ERROR]`** — Cannot mix `partition_by` and `cluster_by` in the same materialization config. |
| **Surrogate Keys (`IDENTITY`)** | Using `IDENTITY` columns on Materialized Views or `AUTO CDC FROM SNAPSHOT` targets | Use `GENERATED ALWAYS/BY DEFAULT AS IDENTITY` on **Delta / Streaming Tables** only | **`[SILENT BUG]`** on MVs (keys may recompute on refresh). **`[ERROR]`** on `AUTO CDC FROM SNAPSHOT` targets. See [[01 - Lakeflow Declarative Pipelines]]. |
| **SCD Type 2 Point-in-Time Join** | Joining facts to SCD2 dim without temporal filter, using `BETWEEN`, or `INNER JOIN` on late facts | `LEFT JOIN` + half-open predicate: `f.order_ts >= d.__START_AT AND (f.order_ts < d.__END_AT OR d.__END_AT IS NULL)` | **`[SILENT BUG]`** *(duplicated or dropped facts)* — Omitting temporal bounds multiplies facts across all versions; **`BETWEEN`** double-matches exact boundary timestamps **and** drops active rows (`__END_AT IS NULL`); **`INNER JOIN`** drops late facts predating the earliest `__START_AT`. |
| **Balanced File Sizes / Compaction** | Giant files slowing Silver merges vs. tiny files slowing Gold BI | `'delta.tuneFileSizesForRewrites' = 'true'` for merge-heavy Silver tables; `OPTIMIZE` / PO for Gold serving tables | **`[SUBOPTIMAL: Write Amp / Latency]`** — Keep file sizes aligned to workload read vs. rewrite pattern. See [[01 - Delta Optimization, Caching & Query Profile]]. |

> [!info]- Deep Dive: How Dirty Keys + `NOT ENFORCED RELY` Produce Contradictory Dashboard Totals
> Suppose `dim_customer` accidentally contains two rows for `customer_key = 'C42'`, and `PRIMARY KEY (customer_key) NOT ENFORCED RELY` (or Metric View `rely: at_most_one_match: true`) is declared:
> - **Query A (`SELECT SUM(f.amount) FROM fact_orders f LEFT JOIN dim_customer d ON f.customer_key = d.customer_key`):** No column from `d` is selected, so Catalyst trusts `RELY` and **eliminates the join entirely** — returning the true headline revenue (e.g., `$1,000`).
> - **Query B (`... GROUP BY d.market_segment`):** Because `d.market_segment` is selected, Catalyst must execute the physical join, multiplying `C42`'s orders by 2 — so the segment breakdown sums to **`$1,080`**! Always enforce uniqueness via expectations or `MERGE` dedup *before* setting `RELY`.

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **YAML v1.1 Comment Stripping** | Writing `# inline comments` inside a v1.1 Metric View YAML definition | Store documentation in explicit YAML **`comment:`** properties | **`[SILENT BUG]`** (lost docs) — Single-line `#` comments are stripped on save in Metric View spec v1.1. |
> | **Relationship Join Predicates** | Putting a measure, aggregate, window function, or generator inside a join condition | Keep relationship join conditions as simple scalar equality predicates | **`[ERROR]`** — Aggregates, windows, measures, and generators are disallowed in relationship joins. |
> | **Star vs. Snowflake Schema** | Normalizing dimensions deeply vs. flat star schema | **Star schema** minimizes join hops/shuffles (ideal for Broadcast + DFP); **Snowflake** avoids dim duplication and can be exposed cleanly through multi-hop Metric View `joins` | **`[SUBOPTIMAL: Shuffle / Redundancy]`** — Trade-off: fewer joins/lower latency (Star) vs. lower dim redundancy (Snowflake). |
> | **Iceberg Open Access** | External engines (Snowflake/Trino/Spark) reading modeled tables | Use managed Iceberg + Liquid Clustering + grant `EXTERNAL USE SCHEMA` | **`[ERROR]`** *(permission denied)* — See [[01 - Access Control & Permission Inheritance]]; external engines require `EXTERNAL USE SCHEMA` and base-table `SELECT` for views. |

---

> [!example]- Unity Catalog Metric View (YAML v1.1 + Joins + Measures + Materialization) & Query
> ```sql
> -- 1. Define ONE governed KPI source of truth using YAML inside SQL DDL
> CREATE OR REPLACE VIEW prod.gold.sales_metrics
> WITH METRICS
> LANGUAGE YAML
> AS $$
> version: 1.1
> comment: "Governed sales analytics metric view (use comment: fields; # comments are stripped on save in v1.1!)"
> source: prod.gold.fact_orders
> filter: order_date >= '2024-01-01'
> joins:
>   - name: customer
>     source: prod.gold.dim_customer
>     on: source.customer_id = customer.customer_id      # alternative: using: [customer_id]; default join type: LEFT OUTER JOIN
>     cardinality: many_to_one                         # default: many_to_one; options: many_to_one | one_to_many
>     rely:
>       at_most_one_match: true                        # NOT validated at runtime! guarantees no fan-out ([SILENT BUG] if duplicates exist)
>   - name: nation
>     source: prod.gold.dim_nation
>     on: customer.nation_id = nation.nation_id
> fields:                                            # YAML v1.1 preferred keyword (legacy `dimensions:` still accepted & used inside materialization below)
>   - name: order_year
>     expr: YEAR(source.order_date)                  # unaggregated dimension attribute
>     comment: "Calendar year of order"
>   - name: market_segment
>     expr: customer.market_segment
>   - name: nation_name
>     expr: nation.nation_name
> measures:
>   - name: net_revenue
>     expr: SUM(source.amount - source.discount)     # inline raw source cols (NEVER reference derived field names!)
>     comment: "Authoritative net revenue KPI"
>   - name: order_count
>     expr: COUNT(source.order_id)
>   - name: avg_order_value
>     expr: SUM(source.amount - source.discount) / COUNT(source.order_id)
> materialization:                                   # [ERROR] if any source table has row filters/masks/ABAC, or if view defines `parameters`!
>   schedule: every 6 hours                          # flat string (e.g. `every 6 hours` or CRON), NOT a nested map!
>   mode: relaxed                                    # allows aggregate-aware rewrite using latest scheduled MV snapshot
>   materialized_views:
>     - name: baseline_flat
>       type: unaggregated                             # full pre-joined base layer accelerating ad-hoc slice queries
>     - name: sales_baseline_agg
>       type: aggregated
>       dimensions:                                    # materialization block uses `dimensions:` (matches top-level `fields:`)
>         - order_year
>         - market_segment
>       measures:
>         - net_revenue
>         - order_count
>       cluster_by:                                    # alternative: `cluster_by: { auto: true }` (cannot mix w/ `partition_by`!)
>         cols:
>           - order_year
>           - market_segment
> $$;
>
> -- 2. Valid query: explicit dimensions + MEASURE(...) wrapper (SELECT * throws [ERROR]!)
> SELECT
>   order_year,
>   market_segment,
>   MEASURE(net_revenue) AS net_revenue,             -- MUST wrap every measure in MEASURE() (or AGG() on older DBR)
>   MEASURE(avg_order_value) AS aov
> FROM prod.gold.sales_metrics
> GROUP BY order_year, market_segment;
> ```

> [!example]- Star Schema Fact/Dim DDL (`NOT ENFORCED RELY`), Liquid Clustering & SCD2 Temporal Join
> ```sql
> -- 1. Dimension table with informational PK (NOT ENFORCED) + RELY optimization hint
> CREATE TABLE prod.gold.dim_customer (
>   customer_id BIGINT GENERATED ALWAYS AS IDENTITY, -- safe on Delta/ST; avoid on MVs (may recompute!)
>   customer_key STRING NOT NULL,
>   market_segment STRING,
>   __START_AT TIMESTAMP,
>   __END_AT TIMESTAMP,
>   CONSTRAINT pk_dim_customer PRIMARY KEY (customer_key) NOT ENFORCED RELY  -- NOT ENFORCED mandatory in UC; default is NORELY (no join elim.)!
> )
> USING DELTA
> CLUSTER BY (customer_key);                       -- max 4 cols; aligns physical layout to join/filter pattern
>
> -- 2. Fact table aligned to filter & join grain + informational FK
> CREATE TABLE prod.gold.fact_orders (
>   order_id BIGINT NOT NULL,
>   customer_key STRING NOT NULL,
>   order_date DATE NOT NULL,
>   order_ts TIMESTAMP NOT NULL,
>   amount DECIMAL(12, 2),
>   discount DECIMAL(12, 2),
>   CONSTRAINT fk_orders_cust FOREIGN KEY (customer_key) REFERENCES prod.gold.dim_customer (customer_key) NOT ENFORCED
> )
> USING DELTA
> CLUSTER BY (order_date, customer_key)            -- date first for time pruning + customer_key for joins
> TBLPROPERTIES (
>   'delta.enableDeletionVectors' = 'true',        -- default: true on newer DBR; speeds row-level updates/deletes
>   'delta.tuneFileSizesForRewrites' = 'false'     -- default: false/auto; Gold read-heavy -> larger balanced files (true for merge-heavy Silver)
> );
>
> -- 3. SCD Type 2 point-in-time join (prevents duplicating facts across historical dimension versions!)
> SELECT
>   f.order_id,
>   d.market_segment AS segment_at_order_time,
>   f.amount - f.discount AS net_revenue
> FROM prod.gold.fact_orders f
> JOIN prod.gold.dim_customer d
>   ON f.customer_key = d.customer_key
>  AND f.order_ts >= d.__START_AT
>  AND (f.order_ts < d.__END_AT OR d.__END_AT IS NULL);  -- NULL __END_AT = currently active version
> ```

> [!question]- Spot the Bug / Quick Self-Check (Multi-Topic Scenarios)
> 1. **Conflicting KPIs + Slow Dashboards:** Five BI dashboards compute `"net revenue"` with slightly different SQL, returning inconsistent numbers and scanning raw fact tables at query time. What is the single best Databricks architecture (matching the Oct 2026 exam blueprint)?
> 2. **Metric View Query & YAML Traps:** An analyst runs `SELECT * FROM prod.gold.sales_metrics;`, and an engineer defines a measure `high_val_rev` using `SUM(amount) FILTER (WHERE is_high_val = true)` where `is_high_val` is a *derived field*. What happens in both?
> 3. **Metric View + ABAC Security Conflict:** A team enables `materialization:` on a Metric View built on top of `prod.silver.customers`, which has an ABAC column mask on `email`, and tries to attach a second ABAC policy directly to the Metric View. What fails?
> 4. **Informational `PK ... RELY` Silent Bug:** An engineer declares `PRIMARY KEY (order_id) NOT ENFORCED RELY` on a Silver table assuming Databricks will reject duplicate inserts, then duplicates slip in from an un-deduped backfill. What happens?
> 5. **High-Cardinality Partitioning vs. Liquid Clustering:** A 200 GB fact table is partitioned by `customer_id` (500,000 distinct values) and joined against a dimension containing an `ARRAY<STRING>` column inside a Metric View join path. Identify both issues.
>
> > [!success]- Reveal Fixes
> > 1. Define `"net revenue"` **once** in a **Unity Catalog Metric View** (governed, reusable KPI definition) backed by **Materialized Views** (or Metric View `materialization`) for fast pre-computed aggregates.
> > 2. **`[ERROR]` (both):** `SELECT *` fails on Metric Views (explicitly select dimensions + wrap every measure in `MEASURE(...)`). Measure expressions cannot reference derived fields by name — inline the underlying source expression inside `FILTER (WHERE ...)`.
> > 3. **`[ERROR]` (both):** You **cannot materialize** a Metric View when any source table uses row filters, column masks, or ABAC policies. You also **cannot apply ABAC directly onto a Metric View** — apply ABAC to underlying source tables only.
> > 4. **`[SILENT BUG]`** — UC PK/FK constraints are **informational only** (never enforced on writes!). With **`RELY`**, the optimizer assumes uniqueness and can silently return wrong counts/results by eliminating joins. Enforce uniqueness in ETL/expectations before setting `RELY`.
> > 5. **(1) `[SUBOPTIMAL: Tiny Files / Metadata]`** — Partitioning 200 GB by 500k `customer_id` values creates extreme small-file overhead; replace with **Liquid Clustering** (`CLUSTER BY (order_date, customer_id)`) + PO compaction. **(2) `[ERROR]`** — Metric View join paths cannot include `ARRAY` or `MAP` columns; flatten them in an upstream table/view first.

## Sources

1. [Unity Catalog metric views | Databricks](https://docs.databricks.com/aws/en/metric-views/)
2. [Metric view YAML syntax & materialization](https://docs.databricks.com/aws/en/metric-views/data-modeling/)
3. [Liquid clustering & compaction best practices](https://docs.databricks.com/aws/en/delta/clustering)
4. Internal links: [[01 - Delta Optimization, Caching & Query Profile]] · [[01 - Lakeflow Declarative Pipelines]] · [[01 - Access Control & Permission Inheritance]]
