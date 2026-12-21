---
exam_sections: [3, 5]
priority: 1
status: complete
tags: [databricks, de-pro, sql, pyspark, delta-lake, variant, merge, windows]
---

# Batch Delta, Advanced SQL & VARIANT

## Universal Rules (Memorize First)

1. **Deduplicate `MERGE` Source First:** Multiple source rows matching the same target key throw an error in Delta `MERGE` — deduplicate with `Window` + `row_number() == 1` (or `QUALIFY`) before executing `.merge()`.
2. **Modern Selective Overwrites (`REPLACE USING` / `REPLACE ON` vs. `replaceWhere` vs. Dynamic Partition):** Prefer **`INSERT ... REPLACE USING (cols)` / `REPLACE ON (cond)`** (`.option("replaceUsing", ...)` / `.option("replaceOn", ...)`) for dynamic overwrites across **Liquid Clustered, unpartitioned, and partitioned** tables (empty source deletes nothing!). `replaceWhere` enforces predicate bounds on partitioned & Liquid Clustered tables. Legacy `partitionOverwriteMode="dynamic"` works on **Hive-partitioned tables ONLY**.
3. **`VARIANT` = Fast Semi-Structured Binary, With Hard Limits:** Faster than `STRING` JSON and more flexible than fixed `STRUCT`, with optional Parquet **shredding** — but `VARIANT` **cannot** be used in partitioning, clustering, Z-ORDER, `GROUP BY`, `ORDER BY`, `DISTINCT`, set ops, or direct comparisons without scalar extraction.
4. **Window Frame Silent Trap:** Adding `ORDER BY` to a window silently sets the default frame to `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` — breaking `LAST_VALUE` unless you declare the full frame. Use `QUALIFY` to filter window outputs cleanly.
5. **Avoid `EXPLODE` + `GROUP BY` and `NOT IN` With `NULL`s:** Transform/filter arrays/maps inline with higher-order functions (`TRANSFORM`, `FILTER`, `AGGREGATE`) instead of exploding, and use `LEFT ANTI JOIN` / `NOT EXISTS` instead of `NOT IN` over nullable subqueries.

---

## Tier 1: Must Know

### Decision Matrix: Semi-Structured Data Storage Picker

| Approach | Schema Flexibility | Read / Filtering Speed | Write / Parse Cost | Key Exam Constraint |
| :--- | :--- | :--- | :--- | :--- |
| **`VARIANT` + Shredding** *(recommended for varying JSON)* | High (no pre-declared fixed schema) | Fast (optimized binary + columnar shredding enables data skipping) | Moderate (`parse_json` at ingest) | No clustering/`GROUP BY`/`DISTINCT`; max **16 MiB**/value; Iceberg **v3+** only |
| **`STRING` + `from_json` / `get_json_object`** | High | Slowest (re-parses text at query time; no skipping) | Lowest at write | Worst BI/query latency & CPU cost |
| **Fixed `STRUCT` (or explicit schema)** | Low (rigid; fails/rescues drift) | Fastest (native columnar Parquet) | Schema enforcement cost | Poor fit for rapidly evolving third-party payloads |
| **Auto Loader `addNewColumns` / `rescue`** | Medium-High (evolves Delta columns or `_rescued_data`) | Fast for promoted columns | Stream restart on new columns (`addNewColumns`) | See [[03 - Auto Loader]] for schema evolution modes |

### Core Exam Traps

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **`VARIANT` Parsing & Extraction** | Malformed JSON or cast mismatch aborting the whole batch | `try_parse_json(str)` instead of `parse_json(str)`; `try_variant_get(v, '$.path', 'TYPE')` or colon syntax `v:path.to.field?::DOUBLE` | **`[ERROR]`** *(runtime)* — `parse_json` throws on invalid JSON; `variant_get` / strict `::` throws on failed cast. **`[SILENT BUG]`** *(wrong null filter)* — JSON `null` inside `VARIANT` ≠ SQL `NULL`! Check `is_variant_null(v)` vs. `v IS NULL`. |
| **`VARIANT` Hard Limitations** | Partitioning/clustering, `GROUP BY`, `ORDER BY`, `DISTINCT`, `=`, set ops, >16 MiB, or Iceberg v2 | Extract/cast to scalar first (`v:id::BIGINT`) before grouping/joining/clustering; keep payloads ≤ **16 MiB**; use Delta or Iceberg **v3+** | **`[ERROR]`** *(plan/write)* on all listed operations when applied directly to raw `VARIANT` columns, values > **16 MiB**, or Iceberg **v2** tables. |
| **Variant Shredding** | Existing tables recreated with `CREATE OR REPLACE TABLE` or altered with `ALTER TABLE` | Explicitly set `'delta.enableVariantShredding' = 'true'` on existing/replaced tables | **`[SUBOPTIMAL: Full Scan]`** — Auto-enabled on brand-new `CREATE TABLE` only (DBR-dependent), **NOT** on `CREATE OR REPLACE TABLE` or `ALTER TABLE`. Shredding extracts common fields into Parquet columns for compression + data skipping. |
| **Batch `MERGE` Deduplication** | Multiple staging rows share the same merge key, or `WHEN NOT MATCHED BY SOURCE` on incremental batch | Deduplicate with `Window.partitionBy(key).orderBy(updated_at.desc())` keeping `rn == 1` (or SQL `QUALIFY`) before `.merge()` | **`[ERROR]`** *(runtime)* — `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` on duplicate matches. **`[SILENT BUG]`** *(data loss / stale overwrite)* — Using `WHEN NOT MATCHED BY SOURCE THEN DELETE` on an **incremental delta batch** (not a full snapshot) silently deletes every active row absent from the batch; omitting `s.updated_at > t.updated_at` lets late rows overwrite newer state. |
| **Selective Batch Overwrite** | `partitionOverwriteMode="dynamic"` on Liquid Clustered, empty `replaceWhere` batch, or `NULL` keys in `REPLACE USING` | **Modern (DBR 16.3+ SQL / 17.2+ all layouts):** `REPLACE USING (cols)` / `REPLACE ON (cond)` (safe on empty DF).<br>**Bounded predicate:** `.option("replaceWhere", "pred")`. | **`[ERROR]`** *(unsupported/conflict)* — `partitionOverwriteMode="dynamic"` fails on unpartitioned & Liquid Clustered tables; `replaceWhere` throws if DF has rows outside `pred`; `replaceUsing`/`replaceOn` cannot combine with `replaceWhere`, `partitionOverwriteMode`, or `overwriteSchema`. **`[SILENT BUG]`** — Default `partitionOverwriteMode="static"` wipes the **whole table**; `dynamic` lets 1 rogue row wipe an entire historical partition; empty DF with `replaceWhere` wipes all rows matching `pred`; `REPLACE USING` treats `NULL != NULL` (use `REPLACE ON` + `<=>` for nullable keys!). |
| **Window Frame Trap** | `LAST_VALUE(col)` returning *current* row, or running `SUM()` jumping across tied `ORDER BY` timestamps | For last value: add `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`.<br>For strict row-by-row running sum: add `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`. | **`[SILENT BUG]`** *(wrong metric)* — Adding `ORDER BY` defaults the frame to **`RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`** (logical peers): breaks `LAST_VALUE` AND sums all tied timestamps together inside `SUM()`. Use `ROW_NUMBER` (1,2,3) vs. `RANK` (1,1,3) vs. `DENSE_RANK` (1,1,2), and `QUALIFY` to filter. |
| **Join & `NULL` Semantics** | `WHERE id NOT IN (SELECT id FROM blocked)` returning 0 rows, or `NULL = NULL` failing in `MERGE` | Replace `NOT IN` with `LEFT ANTI JOIN` or `NOT EXISTS`; use `<=>` (`eqNullSafe`) to match `NULL`s; use `LEFT SEMI JOIN` to avoid 1-to-many fan-out | **`[SILENT BUG]`** *(0 rows / duplicates)* — Even a single `NULL` in a `NOT IN` subquery makes every comparison `UNKNOWN` → returns **0 rows**. `LEFT SEMI JOIN` returns left rows only once (no duplicate multiplication). |

> [!info]- Deep Dive: `VARIANT` Binary Encoding, Parquet Shredding & The JSON `null` vs. SQL `NULL` Truth Table
> - **How Variant Shredding Works:** Raw `VARIANT` stores JSON as a compact binary blob (faster than `STRING`, zero schema lock-in). When `'delta.enableVariantShredding' = 'true'`, Delta extracts frequently appearing typed paths into hidden **columnar Parquet sub-columns** — restoring Parquet compression and min/max file skipping while keeping rare or drifting keys inside the binary fallback blob.
> - **JSON `null` vs. SQL `NULL` Truth Table (Exam Classic):**
>   - **Missing key** (`'{"a":1}'`, evaluating `v:b`): `v:b IS NULL` → **`TRUE`** · `is_variant_null(v:b)` → **`FALSE`** · `v:b::STRING IS NULL` → **`TRUE`**.
>   - **Explicit JSON `null`** (`'{"b":null}'`, evaluating `v:b`): `v:b IS NULL` → **`FALSE`** *(it is a non-null `VARIANT` null token!)* · `is_variant_null(v:b)` → **`TRUE`** · `v:b::STRING IS NULL` → **`TRUE`** *(scalar cast converts JSON `null` to SQL `NULL`)*.

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Higher-Order Functions vs. `EXPLODE`** | Exploding large arrays/maps just to filter or transform elements, then re-aggregating | Use `TRANSFORM(arr, x -> ...)`, `FILTER(arr, x -> ...)`, `AGGREGATE(...)`, `EXISTS(...)`, `MAP_FILTER(...)` | **`[SUBOPTIMAL: Memory / Shuffle]`** — `EXPLODE` + `GROUP BY` multiplies row count and triggers an expensive shuffle. Higher-order functions stay single-pass inside Photon. |
| **`EXPLODE` vs. `EXPLODE_OUTER`** | Missing rows that had empty or `NULL` arrays (or `variant_explode`) | Use `EXPLODE_OUTER(arr)` / `variant_explode_outer(v)` when parent rows must be preserved | **`[SILENT BUG]`** — Plain `EXPLODE` / `variant_explode` silently drops parent rows whose array is empty or `NULL`. |
| **Complex Aggregations** | Running 4 separate scans for metrics, or exact `COUNT(DISTINCT)` OOMing on billions of IDs | Use single-pass `COUNT(*) FILTER (WHERE cond)`, `GROUPING SETS` / `ROLLUP` / `CUBE` + `GROUPING_ID()`, `GROUP BY ALL`, or `APPROX_COUNT_DISTINCT()` | **`[SUBOPTIMAL: Full Scan / Memory]`** — `APPROX_COUNT_DISTINCT` uses HyperLogLog (**5% / `rsd=0.05`** default) for dramatically lower memory/shuffle than exact `COUNT(DISTINCT)`. |
| **Time Travel & `RESTORE`** | Reverting a bad batch overwrite or reading historical state past `VACUUM` window | `SELECT * FROM tbl VERSION AS OF 10;` / `RESTORE TABLE tbl TO VERSION AS OF 10;` | **`[ERROR]`** if underlying data files were already purged by `VACUUM` (default retention: 7 days / 168h). |
| **`SHALLOW CLONE` vs. `DEEP CLONE`** | Copying a multi-TB prod table for CI/staging tests (cost), or relying on a shallow clone after source `VACUUM` | **Dev/CI tests:** `SHALLOW CLONE` (zero-copy metadata pointer)<br>**DR / migration:** `DEEP CLONE` (independent data copy) | **`[SUBOPTIMAL: Cost + Latency]`** (using `DEEP CLONE` for ephemeral CI fixtures). **`[ERROR]`** (running `VACUUM` on the source breaks a `SHALLOW CLONE` once referenced files are purged!). |
| **`VARIANT` Schema Discovery** | Inspecting drifting shapes inside a `VARIANT` column before modeling Silver/Gold | `schema_of_variant(v)` (per row) / `schema_of_variant_agg(v)` (across table); `to_variant_object(struct_or_map)` | Helpful for exploratory profiling and building downstream typed columns or checking shredding candidates. |

> [!info]- Deep Dive: Picking the Right Selective Overwrite (`REPLACE USING` vs. `REPLACE ON` vs. `replaceWhere` vs. Dynamic Partition)
> - **`REPLACE USING (cols)`:** Liquid Clustered, unpartitioned, & partitioned · Empty source deletes **nothing** · Uses `=` (**`NULL != NULL`**, so nullable keys can duplicate!).
> - **`REPLACE ON (expr)`:** Same broad layout support · Empty source deletes **nothing** · Custom boolean predicate supports **`<=>` (NULL-safe)** matching.
> - **`replaceWhere`:** Partitioned & Liquid Clustered · Rejects out-of-range rows (`[ERROR]`) · **Empty source deletes everything matching the predicate (`[SILENT BUG]`)!**
> - **`partitionOverwriteMode="dynamic"`:** **Hive-partitioned only** · 1 rogue row silently wipes an entire historical partition (`[SILENT BUG]`); omitting it falls back to default `"static"`, wiping the **entire table**.

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **`RANGE` vs. `ROWS` Windows** | Rolling 7-day average when dates have gaps | `RANGE BETWEEN INTERVAL '7' DAY PRECEDING AND CURRENT ROW` (logical time window) | **`[SILENT BUG]`** — `ROWS BETWEEN 6 PRECEDING AND CURRENT ROW` counts physical *rows* (wrong when days are missing). `RANGE` requires exactly one numeric/date/timestamp `ORDER BY` key. |
> | **`MERGE WITH SCHEMA EVOLUTION`** | Upstream adds a new column during a batch `MERGE` | `MERGE WITH SCHEMA EVOLUTION INTO t USING s ...` (or `spark.databricks.delta.schema.autoMerge.enabled=true`) | **`[ERROR]`** *(schema mismatch without it; `autoMerge` defaults to `false`)* — Automatically adds new source columns inside the atomic `MERGE` commit without a separate `ALTER TABLE`. |
> | **Skewed Many-to-Many Joins** | One hot key (e.g., `customer_id = NULL` or `'UNKNOWN'`) stalls 1 task | Filter/isolate `NULL` keys before join, rely on AQE `skewJoin`, or salt the hot key | **`[SUBOPTIMAL: Latency / Spill]`** — AQE splits skewed partitions automatically on single-key joins; filter dummy keys when safe. |
> | **Serializing `VARIANT` Outward** | Sending `VARIANT` to Kafka/REST sinks | `to_json(variant_col)` | **`[ERROR]`** *(unsupported sink type)* — Kafka/HTTP sinks expect `STRING`/`BINARY` payloads rather than internal `VARIANT` representation. |

---

> [!example]- `VARIANT` Table, Shredding, Extraction & `variant_explode_outer` (SQL & PySpark)
> ```sql
> -- 1. Create table with VARIANT + explicit shredding property
> CREATE OR REPLACE TABLE prod.bronze.events_v (
>   event_id STRING,
>   event_date DATE,                                    -- scalar column for clustering (NEVER cluster on VARIANT!)
>   payload VARIANT                                     -- optimized binary JSON; max 16 MiB per value; Iceberg v3+ only
> )
> CLUSTER BY (event_date)
> TBLPROPERTIES (
>   'delta.enableVariantShredding' = 'true'             -- auto-on for NEW CREATE TABLE only; NOT auto-on for CREATE OR REPLACE or ALTER TABLE!
> );
>
> -- 2. Ingest safely (try_parse_json returns NULL on malformed JSON instead of throwing)
> INSERT INTO prod.bronze.events_v
> SELECT
>   event_id,
>   CAST(event_ts AS DATE),
>   try_parse_json(raw_json_str)                        -- vs. parse_json(): throws [ERROR] on invalid JSON
> FROM prod.raw.raw_json_strings;
>
> -- 3. Extract fields via colon shorthand, try_variant_get, ?:: try-cast & handle JSON null vs SQL NULL
> -- variant_explode outputs (pos INT, key STRING, value VARIANT); array elements have key=NULL
> SELECT
>   event_id,
>   payload:user.id::BIGINT AS user_id,                 -- shorthand equivalent to CAST(variant_get(payload, '$.user.id', 'BIGINT') AS BIGINT)
>   payload:amt?::DECIMAL(10,2) AS amt_shorthand,       -- ?:: try-cast shorthand: returns NULL instead of throwing on bad cast
>   try_variant_get(payload, '$.amt', 'DECIMAL(10,2)') AS amt,  -- returns NULL on missing path OR cast error (vs. variant_get which throws)
>   is_variant_null(payload:discount) AS has_json_null, -- TRUE only for JSON literal null (distinct from SQL NULL when key is missing!)
>   item_tvf.val:sku::STRING AS sku                     -- item_tvf.val IS the VARIANT element (do NOT write item.value:sku unless literal "value" key exists!)
> FROM prod.bronze.events_v,
> LATERAL variant_explode_outer(payload:items) AS item_tvf(pos, key, val)  -- modern TVF lateral correlation; OUTER keeps empty/NULL arrays
> WHERE payload:event_type::STRING = 'purchase';
> ```
>
> ```python
> from pyspark.sql import functions as F
>
> parsed_df = (
>     raw_df
>     .withColumn("payload", F.try_parse_json("raw_json_str"))   # or F.parse_json() to fail fast on malformed JSON
>     .withColumn("amount", F.try_variant_get("payload", "$.amt", "double"))
> )
>
> # PySpark TVF equivalent for exploding a VARIANT literal/expression
> exploded_df = spark.tvf.variant_explode(F.parse_json(F.lit('["hello", "world"]')))
> ```

> [!example]- Advanced SQL: Windows (`QUALIFY`, `LAST_VALUE`), Conditional Aggs & Higher-Order Functions
> ```sql
> -- 1. Window traps: LAST_VALUE full frame, RANGE time window & QUALIFY (no wrapper subquery!)
> SELECT
>   customer_id,
>   order_ts,
>   amount,
>   -- TRAP: omitting frame defaults to RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW -> returns current row!
>   LAST_VALUE(amount) OVER (
>     PARTITION BY customer_id
>     ORDER BY order_ts
>     ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING  -- full partition frame required for true last value
>   ) AS latest_amount,
>   SUM(amount) OVER (
>     PARTITION BY customer_id
>     ORDER BY order_ts
>     RANGE BETWEEN INTERVAL '7' DAY PRECEDING AND CURRENT ROW  -- logical 7-day window (handles missing days!)
>   ) AS rolling_7d_spend
> FROM prod.silver.orders
> QUALIFY ROW_NUMBER() OVER (
>   PARTITION BY customer_id
>   ORDER BY order_ts DESC                                      -- ROW_NUMBER: 1,2,3 | RANK: 1,1,3 | DENSE_RANK: 1,1,2
> ) <= 3;
>
> -- 2. Single-pass conditional aggregation + GROUPING SETS (avoids multiple scans)
> SELECT
>   region,
>   channel,
>   GROUPING_ID(region, channel) AS grp_id,                     -- bitmask distinguishing subtotal/grand-total NULLs from real NULLs
>   COUNT(*) FILTER (WHERE status = 'COMPLETED') AS completed_cnt,
>   APPROX_COUNT_DISTINCT(customer_id) AS approx_buyers         -- default rsd=0.05 (HyperLogLog); far lower memory than exact COUNT(DISTINCT)
> FROM prod.silver.orders
> GROUP BY GROUPING SETS ((region, channel), (region), ());
>
> -- 3. Higher-order array functions (single pass; avoids EXPLODE + GROUP BY shuffle)
> SELECT
>   order_id,
>   TRANSFORM(
>     FILTER(items, i -> i.price > 0),                          -- drop free/invalid items inline
>     i -> i.price * i.qty                                      -- compute line totals without exploding rows
>   ) AS positive_line_totals,
>   AGGREGATE(items, CAST(0 AS DECIMAL(10,2)), (acc, i) -> acc + i.price * i.qty) AS order_total
> FROM prod.silver.orders_nested;
> ```

> [!example]- Idempotent Batch `MERGE`, `replaceWhere` vs. Dynamic Overwrite & Time Travel
> ```python
> from delta.tables import DeltaTable
> from pyspark.sql import functions as F, Window
>
> # 1. Deduplicate source by merge key FIRST — duplicate matches throw DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE
> w = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
> deduped_updates = (
>     staging_df
>     .withColumn("rn", F.row_number().over(w))
>     .filter(F.col("rn") == 1)
>     .drop("rn")
> )
>
> target = DeltaTable.forName(spark, "prod.silver.orders")
>
> # SCD Type 1 Upsert (guarded so stale late records never overwrite newer state)
> (
>     target.alias("t")
>     .merge(deduped_updates.alias("s"), "t.order_id = s.order_id")
>     .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")  # omit condition only if source is strictly newer
>     .whenNotMatchedInsertAll()
>     # .whenNotMatchedBySourceDelete()                               # uncomment for full-snapshot syncs only!
>     .execute()
> )
>
> # Global Insert-Only Deduplication (immutable event tables without unbounded streaming state)
> (
>     target.alias("t")
>     .merge(deduped_updates.alias("s"), "t.event_id = s.event_id")
>     .whenNotMatchedInsertAll()
>     .execute()
> )
> ```
>
> ```python
> # 2. Selective Batch Overwrite: REPLACE USING/ON vs. replaceWhere vs. partitionOverwriteMode
> # Pattern A (Modern, DBR 17.2+ all layouts): replaceUsing / replaceOn (empty DF deletes NOTHING!)
> (
>     backfill_df.write
>     .mode("overwrite")
>     .option("replaceUsing", "event_date, region")                   # standard '=' match (NULL != NULL); mutually exclusive w/ replaceWhere & overwriteSchema
>     .saveAsTable("prod.silver.daily_sales")
> )
> (
>     backfill_df.alias("s").write
>     .mode("overwrite")
>     .option("targetAlias", "t")
>     .option("replaceOn", "s.event_date <=> t.event_date")           # NULL-safe match using '<=>'
>     .saveAsTable("prod.silver.daily_sales")
> )
>
> # Pattern B: replaceWhere — works on BOTH Hive-partitioned AND Liquid Clustered tables
> # WARNING: throws [ERROR] if DF has rows outside predicate; [SILENT BUG] empty DF wipes ALL rows matching predicate!
> (
>     backfill_df.write
>     .format("delta")
>     .mode("overwrite")                                              # options: append|overwrite|errorifexists|ignore (autoMerge default: false)
>     .option("replaceWhere", "event_date >= '2026-12-01' AND event_date <= '2026-12-07'")
>     .saveAsTable("prod.silver.daily_sales")
> )
>
> # Pattern C (Legacy): dynamic partition overwrite — Hive-partitioned tables ONLY (NOT Liquid Clustered!)
> (
>     backfill_df.write
>     .format("delta")
>     .mode("overwrite")
>     .option("partitionOverwriteMode", "dynamic")                    # default: static (overwrites entire table!); 1 rogue row wipes its partition
>     .saveAsTable("prod.silver.partitioned_sales")
> )
> ```
>
> ```sql
> -- SQL Dynamic Data Overwrite (DBR 16.3+; works on partitioned, unpartitioned & Liquid Clustered tables)
> INSERT INTO prod.silver.daily_sales
> REPLACE USING (event_date, region)
> SELECT * FROM staging_daily_sales;
>
> -- 3. Time-travel read, rollback & Delta clones
> SELECT * FROM prod.silver.accounts VERSION AS OF 10;                -- alternative: TIMESTAMP AS OF '2026-12-01 00:00:00'
> RESTORE TABLE prod.silver.accounts TO VERSION AS OF 10;             -- creates a new commit restoring snapshot v10 ([ERROR] if VACUUM purged v10)
>
> -- SHALLOW CLONE: fast zero-copy metadata pointer for CI/staging tests (independent ACLs; breaks if source VACUUMs referenced files!)
> CREATE OR REPLACE TABLE ci_dev.silver.accounts_test SHALLOW CLONE prod.silver.accounts;
> -- DEEP CLONE: copies data + metadata independently (use for DR, cross-region migration, or long-lived archival backups)
> CREATE OR REPLACE TABLE dr_cat.silver.accounts_bk DEEP CLONE prod.silver.accounts;
> ```

> [!question]- Spot the Bug / Quick Self-Check (Multi-Topic Scenarios)
> 1. **Iceberg + `VARIANT` Modeling:** An engineer creates a `VARIANT` table with `CLUSTER BY (payload)`, runs `SELECT payload, COUNT(*) FROM events GROUP BY payload`, and stores 25 MiB JSON documents into an **Iceberg v2** table. List **all four** `[ERROR]` conditions.
> 2. **Variant Shredding + JSON `null`:** A team runs `CREATE OR REPLACE TABLE bronze.events (id INT, payload VARIANT)` without table properties and later checks `WHERE payload:coupon IS NULL` expecting to isolate *only* keys explicitly set to JSON `null`. What two subtle issues occur?
> 3. **Silent Window + `NOT IN` Combo:** A SQL query computes `LAST_VALUE(status) OVER (PARTITION BY acct_id ORDER BY ts)` and filters `WHERE acct_id NOT IN (SELECT acct_id FROM blocked_accts)` (where 1 row has `acct_id IS NULL`). What does it return?
> 4. **`EXPLODE` OOM vs. Higher-Order Function:** A pipeline calls `EXPLODE(line_items)` on 500M orders just to multiply `price * qty` and `GROUP BY order_id` back into an array, hitting massive shuffle spill. It also drops orders with empty `line_items`. What is the optimal fix?
> 5. **Backfill + Duplicate `MERGE` Keys:** A weekly backfill runs `.mode("overwrite").option("partitionOverwriteMode", "dynamic")` on a **Liquid Clustered** table, and a second job runs `MERGE` on raw staging events without deduplicating `order_id`. What happens in each?
>
> > [!success]- Reveal Fixes
> > 1. **(1)** Cannot cluster/partition/Z-ORDER on `VARIANT` (extract scalar column instead). **(2)** Cannot `GROUP BY` raw `VARIANT` (cast/extract scalar first). **(3)** Max **16 MiB** per single `VARIANT` value. **(4)** Iceberg **v2** does not support `VARIANT` — requires Iceberg **v3+**.
> > 2. **(1) `[SUBOPTIMAL: Full Scan]`** — `CREATE OR REPLACE TABLE` does **not** auto-enable Variant Shredding; set `'delta.enableVariantShredding' = 'true'`. **(2) `[SILENT BUG]`** — JSON `null` ≠ SQL `NULL`; use `is_variant_null(payload:coupon)` to detect literal JSON `null`.
> > 3. **`[SILENT BUG]` (both):** `LAST_VALUE` with `ORDER BY` defaults to `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` (returns *current* row — add `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`). And `NOT IN` with any `NULL` in the subquery returns **0 rows** — use `LEFT ANTI JOIN` or `NOT EXISTS`.
> > 4. **`[SUBOPTIMAL: Shuffle/Memory]` + `[SILENT BUG]`:** Replace `EXPLODE` + `GROUP BY` with single-pass **`TRANSFORM(line_items, x -> x.price * x.qty)`** (or `FILTER`/`AGGREGATE`) — zero row multiplication, keeps empty arrays intact, runs inside Photon. (If exploding is genuinely needed, use `EXPLODE_OUTER` to avoid dropping empty/`NULL` rows.)
> > 5. **(1) `[ERROR]` / `[SILENT BUG]`** — `partitionOverwriteMode="dynamic"` works only on Hive-partitioned tables; prefer **`.option("replaceUsing", ...)` / `.option("replaceOn", ...)`** (safe on empty DF) or bounded `.option("replaceWhere", "...")` on Liquid Clustered tables. **(2) `[ERROR]`** — `MERGE` throws `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`; deduplicate source via `Window` + `row_number() == 1` (or `QUALIFY`) first.

## Sources

1. [VARIANT data type & functions | Databricks](https://docs.databricks.com/aws/en/sql/language-manual/data-types/variant-type)
2. [Variant shredding in Delta Lake](https://docs.databricks.com/aws/en/delta/variant-shredding)
3. [Delta Lake `MERGE INTO` & `replaceWhere`](https://docs.databricks.com/aws/en/delta/merge)
4. Internal links: [[01 - Delta Optimization, Caching & Query Profile]] · [[03 - Auto Loader]] · [[03 - Testing & Debugging]]
