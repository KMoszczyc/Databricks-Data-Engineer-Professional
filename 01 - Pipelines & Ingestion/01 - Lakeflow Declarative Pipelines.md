---
exam_sections: [1, 2, 3, 4]
priority: 1
status: complete
tags: [databricks, de-pro, ldp, sdp, auto-cdc, iceberg]
---

# Lakeflow Declarative Pipelines

*Lakeflow Spark Declarative Pipelines (LDP/SDP) replaces the legacy `dlt` module with `from pyspark import pipelines as dp` in Python and uses `CREATE OR REFRESH` / `CREATE FLOW` / `AUTO CDC INTO` in SQL. New Unity Catalog pipelines do not use the legacy `LIVE.` prefix — reference tables directly by name (or 3-level UC name). Some features below (such as Serverless incremental MV refresh and `pipeline_events`) require Serverless or recent Databricks Runtimes.*

## Universal Rules (Memorize First)

1. **Modern API & UC Naming:** Use `from pyspark import pipelines as dp` (not legacy `dlt`), `@dp.temporary_view` (not `@dlt.view`), and `create_auto_cdc_flow()` (not `apply_changes`). Do not use the legacy `LIVE.` prefix in Unity Catalog pipelines — it is silently ignored in default publishing mode.
2. **Streaming Table (ST) vs. Materialized View (MV):** Streaming source (`STREAM` / `readStream`), append-only ingestion, or `AUTO CDC` target → **ST**. Aggregations, joins with late-arriving updates/deletes, or batch sources → **MV**. Never put `STREAM` inside an MV or point an MV at non-replayable sources (Kafka, Auto Loader).
3. **Pure, Lazy Dataset Functions:** Never call Spark actions or writers (`collect`, `count`, `toPandas`, `save`, `saveAsTable`, `start`, `toTable`) or `pivot()` inside dataset functions — pipeline code is evaluated multiple times during planning.
4. **Pipeline Mode ≠ Table Type:** **Triggered vs. Continuous** is independent of ST vs. MV — both dataset types can run in either mode. Standalone MVs/STs always run Triggered; for new continuous workloads, Databricks prefers a continuous Lakeflow Job over the legacy built-in continuous setting.
5. **Iceberg Target Rules (Managed Iceberg vs. UniForm Iceberg):**
   - **Native Managed Iceberg (`format="iceberg"` / `USING ICEBERG`):** Requires Unity Catalog + **Liquid Clustering (`cluster_by` / `CLUSTER BY`)** (`partition_cols` / `PARTITIONED BY` throws **`[ERROR]`**), rejects **`AUTO CDC`** (`MANAGED_TABLE_DOES_NOT_SUPPORT_CDC` **`[ERROR]`**) and **`REPLACE WHERE` / `REPLACE USING`** flows, and uses native Iceberg v3 automatic change tracking instead of legacy `'delta.enableChangeDataFeed' = 'true'`.
   - **`AUTO CDC` Target Readable as Iceberg (UniForm):** Use a standard Delta-backed Streaming Table with **UniForm** enabled (`'delta.enableIcebergCompatV3' = 'true'` — or `'delta.enableIcebergCompatV2' = 'true'` + `'delta.columnMapping.mode' = 'name'` — plus `'delta.universalFormat.enabledFormats' = 'iceberg'`) so incremental SCD1/SCD2 CDC updates generate Iceberg metadata asynchronously for external Iceberg REST engines.

---

## Tier 1: Must Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **ST vs. MV** | Choosing **Streaming Table (ST)** vs. **Materialized View (MV)** | **ST:** Kafka, Auto Loader, append-only ingestion, or sources where old data is deleted/archived.<br>**MV:** Aggregations, mutable dimension joins needing full historical accuracy, or batch sources. | **`[ERROR]`** *(plan-time)* if `STREAM` / `readStream` is used inside an MV or if converting ST ↔ MV in place without dropping/renaming. **`[SILENT BUG]`** *(data loss)* if an MV points at a non-replayable or retention-pruned source (Kafka, Auto Loader, pruned Delta table) and later falls back to a full recompute. |
| **ST vs. MV** | Time Travel on a Materialized View | Run `VERSION AS OF` / `TIMESTAMP AS OF` on **Streaming Tables** only. | **`[ERROR]`** *(runtime)* — Delta Lake time-travel queries are supported on Streaming Tables, **not** on Materialized Views. |
| **Pipeline Code Rules** | Calling Spark actions (`collect`, `count`, `save`, `start`) or `pivot()` inside dataset functions | Return an unexecuted lazy DataFrame; replace `pivot()` with conditional aggregation (`CASE WHEN` / `F.when`). | **`[ERROR]`** *(plan/eval-time)* — Dataset code runs multiple times during planning; actions break execution, and `pivot()` is unsupported because it requires eager data loading to infer output columns. |
| **Flows & Backfills** | `UNION`ing multiple streaming sources into one ST, duplicate definitions, or renaming a flow | Declare an empty ST, then attach separate `@dp.append_flow` / `CREATE FLOW ... INSERT INTO` blocks.<br>One-time backfill: `@dp.append_flow(..., once=True)` / `INSERT INTO ONCE`. | **`[SUBOPTIMAL: Recompute]`** — `UNION` inside one ST forces a full refresh when onboarding a new source later. **`[ERROR]`** — Defining the same target dataset twice across pipelines (except multiple append flows targeting one ST). **`[SILENT BUG]`** — Renaming a flow resets its streaming checkpoint and re-ingests history; `once=True` flows re-run **only** on a Full Refresh. |
| **Expectations** | Wrong decorator order, unsupported targets, or default warn-only action | Place `@dp.expect*` **below** `@dp.table` / `@dp.materialized_view` / `@dp.temporary_view`.<br>For standard `AUTO CDC`, declare constraints on the **target streaming table** (`CREATE OR REFRESH STREAMING TABLE` / `dp.create_streaming_table(..., expect_all_or_drop=...)`).<br>Quarantine via a shared `@dp.temporary_view` tagging `is_quarantined` and splitting into two downstream tables. | **`[ERROR]`** *(plan/validation)* — Putting `@dp.expect*` above `@dp.table`/`@dp.materialized_view`/`@dp.temporary_view`; using subqueries/aggregates/windows in constraint SQL; or attaching expectations to `@dp.append_flow`, `AUTO CDC FROM SNAPSHOT`, `REPLACE WHERE` flows, or sinks (standard stream-based `AUTO CDC` target STs **DO** support table-level expectations). **`[SILENT BUG]`** — Default `@dp.expect` / `EXPECT (...)` with no `ON VIOLATION` clause **retains bad rows** and only logs `failed_records`. |
| **`AUTO CDC` (SCD 1 & 2)** | Missing `__START_AT`/`__END_AT`, `TRUNCATE` on SCD 2, `NULL` sequence keys, or dirty CDF input | Include `__START_AT` and `__END_AT` whenever defining an explicit SCD 2 target schema.<br>Filter `_change_type != 'update_preimage'` before feeding Delta CDF into `AUTO CDC`.<br>Use `TRACK HISTORY ON (...)` (or `track_history_except_column_list`) to limit which columns trigger new SCD 2 versions. | **`[ERROR]`** *(validation/runtime)* — Missing `__START_AT`/`__END_AT` on explicit SCD 2 schema; `APPLY AS TRUNCATE WHEN` on SCD 2 (SCD 1 only); passing **both** `track_history_column_list` and `track_history_except_column_list` (mutually exclusive, SCD 2 only); **`NULL` values in `SEQUENCE BY`** (must be sortable & non-null); plain downstream `spark.readStream` failing on non-append CDC commits unless `skipChangeCommits=True` or read via MV/CDF. **`[SILENT BUG]`** *(corrupt history)* — Unfiltered Delta CDF `update_preimage` rows share `_commit_version` and feed stale pre-update values downstream. *(Requires Serverless or Pro/Advanced.)* |
| **Full Refresh** | Accidental Full Refresh wiping historical ST data or breaking downstream STs | Protect irreplaceable/manually-edited STs with `TBLPROPERTIES (pipelines.reset.allowed = false)`. | **`[SILENT BUG]`** *(permanent data loss)* — Full Refresh wipes ST data and resets checkpoints; history is **lost** if the source aged out old events (e.g., expired Kafka/CDC). **`[ERROR]`** *(runtime)* — Refreshing an upstream ST fails dependent downstream STs unless also refreshed (or `skipChangeCommits=True` is set); attempting to reset a table with `pipelines.reset.allowed = false` is blocked (incremental writes keep running). |
| **MV Incremental Refresh** | MV silently falls back to expensive **Full Recompute** | Run on **Serverless** compute and enable **Row Tracking** + **Deletion Vectors** on source tables.<br>Inspect `event_type = 'planning_information'` for technique (**`ROW_BASED`**, **`PARTITION_OVERWRITE`**, **`APPEND_ONLY`**, **`GROUP_AGGREGATE`** vs. **`FULL_RECOMPUTE`**); fix `TOO_MANY_FILE_ACTIONS` by refreshing more often or writing larger files. | **`[SUBOPTIMAL: Cost / Latency]`** — Incremental refresh works **only on Serverless** (classic always recomputes). `TOO_MANY_FILE_ACTIONS` counts *every* data-changing file action on the base table — **including writes filtered out by the MV's own `WHERE` clause**. Always falls back to `FULL_RECOMPUTE` for: `WITH RECURSIVE`, reading a view with expectations, or an MV with a `DROP` expectation plus `NOT NULL` columns. |
| **Execution Modes** | Confusing **Triggered vs. Continuous** with **ST vs. MV**, or **Dev vs. Prod** | **Triggered:** 10m/hourly/daily freshness (lower cost; stops when done).<br>**Continuous:** 10s to a few minutes latency (always running; supports Serverless stream pipelining and target freshness).<br>**Prod (`development: false`):** enables auto-retries & prod validations. | **`[SUBOPTIMAL: Cost]`** — Pipeline mode is **independent** of table type — both STs and MVs run in either mode. Standalone MVs/STs always run Triggered. For new continuous workloads, Databricks prefers a **continuous Lakeflow Job** over the legacy built-in continuous setting. |
| **Managed Iceberg vs. UniForm Iceberg** | Using Hive partitioning, `AUTO CDC`, or Delta CDF on `format="iceberg"`, or needing Iceberg-readable `AUTO CDC` | Native Managed Iceberg: define `cluster_by` (Liquid Clustering) + Iceberg v3 change tracking.<br>**`AUTO CDC` readable as Iceberg:** use a **Delta ST + UniForm** (`delta.enableIcebergCompatV3=true` + `delta.universalFormat.enabledFormats='iceberg'`). | **`[ERROR]`** *(plan/validation)* — Managed Iceberg tables in pipelines reject Hive-style `partition_cols`, `REPLACE WHERE`/`REPLACE USING` flows, and `AUTO CDC` (`MANAGED_TABLE_DOES_NOT_SUPPORT_CDC`). UniForm V2 additionally requires `delta.columnMapping.mode = 'name'`. |

> [!info]- Deep Dive: How `AUTO CDC` Out-of-Order Sequencing, Tombstones & Serverless MV Incremental Planning Work Under the Hood
> - **`AUTO CDC` Sequencing & Why Downstream `readStream` Fails:** Internally, `AUTO CDC` stores target rows in a Delta table with hidden metadata and uses `SEQUENCE BY` to order incoming events deterministically. When a **late out-of-order** event arrives for an existing key, SCD Type 2 retroactively splits/closes the affected `__START_AT`/`__END_AT` interval (emitting Delta `UPDATE` and `DELETE` commits rather than pure `ADD` appends). Because plain `spark.readStream.table(...)` assumes append-only commits, it fails on those commits unless you pass `skipChangeCommits=True` (unsafe for mixed commits — see [[02 - Structured Streaming]]), enable CDF, or read via a **Materialized View**.
> - **Tombstones Prevent Zombie Keys:** When a `DELETE` event arrives, `AUTO CDC` retains a **tombstone** for the deleted key for `pipelines.cdc.tombstoneGCThresholdInSeconds` (default **`86400`s = 24 hours**). If a delayed older `UPDATE` arrives before the tombstone expires, it is discarded instead of resurrecting the deleted row.
> - **`AUTO CDC FROM SNAPSHOT` Diffing:** When no CDC log exists, `FROM SNAPSHOT` hashes/diffs consecutive full snapshots to synthesize inserts, updates, and **implicit deletes** (keys present in snapshot *N−1* but absent in snapshot *N*) — which is why `SEQUENCE BY` is not needed and why `AUTO CDC FROM SNAPSHOT` forbids expectations and `IDENTITY` columns.
> - **Serverless MV Incremental Planning:** On Serverless, the planner reads source **Row Tracking** (`delta.enableRowTracking = true`) + **Deletion Vectors** (or Iceberg v3 row lineage) to pick `ROW_BASED`, `PARTITION_OVERWRITE`, `APPEND_ONLY`, or `GROUP_AGGREGATE` instead of `FULL_RECOMPUTE`. If upstream micro-batches spam tiny files, the delta action log crosses the planner's `TOO_MANY_FILE_ACTIONS` threshold — counting **every** source file action even if the MV's `WHERE` clause filters those rows out — causing an automatic fallback to `FULL_RECOMPUTE`.

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Sinks** | Trying to use sinks in SQL, with batch queries, with `AUTO CDC`, or expecting Full Refresh cleanup | Define sinks in **Python only** via `dp.create_sink` (`kafka`, `delta`, custom Python data sources), `@dp.foreach_batch_sink` (micro-batch `(df, batch_id)` on **driver**), or `@dp.foreach_sink` (row-by-row on **executors**); feed via `@dp.append_flow` or `@dp.update_flow`. | **`[ERROR]`** *(plan/validation)* — Sinks reject SQL, batch queries, `create_auto_cdc_flow`, and expectations; `update_flow` does not support Delta table sinks. **`[SILENT BUG]`** *(external side-effect drift)* — **Full Refresh does NOT delete previously written sink data**. |
| **`REPLACE WHERE` Flows & Ad-Hoc DML** | Mixing `REPLACE WHERE` with `AUTO CDC`/append flows, or running external DDL on a UC ST | Use `CREATE FLOW ... INSERT INTO tbl REPLACE WHERE <pred>` for rolling batch slice overwrites (standalone target only).<br>Direct DML (`DELETE`/`UPDATE`/`MERGE`, e.g., GDPR) is allowed on UC STs — protect with `pipelines.reset.allowed = false`. | **`[ERROR]`** *(plan/validation)* — A `REPLACE WHERE` target cannot share `AUTO CDC` or `append_flow` flows, rejects expectations, and blocks external schema-altering DDL (`ALTER TABLE ... ADD/DROP COLUMN`) outside the pipeline. **`[SILENT BUG]`** *(data loss)* — Ad-hoc DML edits on a UC ST are **silently wiped** by a future Full Refresh unless `pipelines.reset.allowed = false`. |
| **`foreach_batch_sink`** | Silent skipped/duplicate writes after a Full Refresh | Handle `batch_id == 0` explicitly (e.g., rotate `txnAppId` on Delta writes or make writes idempotent). | **`[SILENT BUG]`** *(dropped batches)* — A `batch_id` of `0` signals either initial stream start or the start of a **Full Refresh**, resetting the counter while Delta still holds the old `txnVersion` high-water mark. |
| **Late-Arriving Deletes** | Late CDC delete arrives past default tombstone window | Raise `pipelines.cdc.tombstoneGCThresholdInSeconds` (e.g., above `129600` for a 36-hour lag). | **`[SILENT BUG]`** *(zombie rows)* — Default tombstone retention is **24 hours (`86400` seconds)** — raising it prevents delayed updates from resurrecting deleted keys. |
| **Event Log** | Other users cannot query the event log, or deleting it breaks the pipeline | Query across all workspace pipelines via `system.lakeflow.pipeline_events`.<br>For a single pipeline, query `SELECT * FROM event_log('pipeline_id')` or explicitly **publish** the event log to UC in pipeline settings. | **`[ERROR]`** *(permission/update failure)* — Default UC event logs are hidden tables (`event_log_{pipeline_id}`) readable **only by the run-as user**. **Never delete** a published event log or its catalog/schema — future updates can fail. Delivery is best-effort. See [[02 - Lakehouse Alerts & Event Logs]]. |
| **Schema & Stateful Evolution** | Non-backward-compatible changes fail an ST update | Enable column mapping (`delta.columnMapping.mode = 'name'`) early; to avoid Full Refresh, add a new column/flow or new ST + union via a view. | **`[ERROR]`** *(update blocked without reset)* / **`[SUBOPTIMAL: Recompute]`** — Column renames (without column mapping), type narrowing (`BIGINT` → `INT`), incompatible type changes (`STRING` → `INT`), hard column drops, and changing agg/join/dedup keys all require a **Full Refresh**. |
| **Metaprogramming** | Defining `@dp.materialized_view` or `@dp.table` inside a Python `for` loop | Wrap the `@dp.*` decorator inside a factory function (`def register_mv(region): ...`) called from the loop. | **`[SILENT BUG]`** *(wrong filters/data)* — Classic Python late-binding closure trap — without a wrapper function, every generated table binds to the **last** loop value. |
| **Backfilling `AUTO CDC`** | Combining initial snapshot hydration with an ongoing `AUTO CDC` feed | Attach an `AUTO CDC FROM SNAPSHOT` (`once=True` / `ONCE`) flow alongside ongoing `AUTO CDC` flows on the same target; in Python, `source=` accepts either a **table/view name** or a **callable** `next_snapshot_and_version(latest_version) -> (df, version) \| None` (optional `depends_on` orders staged flows). | **`[ERROR]`** *(validation)* — Supported for **SCD Type 1 only** (not SCD Type 2 or bitemporal), requires **Triggered** mode, identical key names/casing, matching sequence/version data types, no snapshot expectations, and no `IGNORE NULL UPDATES`. |
| **Layout & Trigger Tuning** | Mixing Z-ORDER or setting pipeline-wide `pipelines.trigger.interval` across mixed flows | Use `CLUSTER BY (...)` or `CLUSTER BY AUTO` (`cluster_by_auto=True`).<br>Set `pipelines.trigger.interval` per table rather than pipeline-wide. | **`[SUBOPTIMAL: Cost / Latency]`** — Liquid Clustering replaces Z-ORDER. Default trigger intervals vary by flow type: **4s** streaming, **1m** complete Delta, **10m** complete non-Delta, **5m** real-time. |

> [!info]- Deep Dive: Production Schema Evolution & Zero-Refresh Flow Migration
> - **Why Full Refresh Is Dangerous on Streaming Tables:** A Full Refresh executes `TRUNCATE` + deletes the RocksDB checkpoint directory for the affected table. For an **MV** backed by retained Delta tables, that only costs compute; for an **ST** fed by Kafka (7-day retention) or pruned cloud landing buckets, it permanently destroys historical data.
> - **Zero-Refresh Escape Hatch:** When you must change a stateful key, rename a column without `delta.columnMapping.mode = 'name'`, or onboard a breaking source schema without losing history: **(1)** protect the existing table with `'pipelines.reset.allowed' = 'false'`; **(2)** freeze or rename nothing on the old flow (remember renaming resets checkpoints!); **(3)** either add a **new parallel ST** + expose a `UNION ALL` view to downstream BI, or add a **new nullable column** and backfill via a dedicated `once=True` append flow.

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **Identity Columns** | Surrogate keys changing unexpectedly or failing on CDC tables | Use `GENERATED ALWAYS/BY DEFAULT AS IDENTITY` on **Streaming Tables** only. | **`[ERROR]`** on `AUTO CDC FROM SNAPSHOT` targets; **`[SILENT BUG]`** on MVs (identity values may recompute during MV refreshes). |
> | **Python Closure Size Limit** | `FileNotFoundError: .../broadcast__python` (`SQLSTATE 38000`) on Serverless / Standard compute | Set a pipeline **environment version** (uses Spark Connect), or load large models/dicts from a UC Volume / workspace file or table join inside the UDF. | **`[ERROR]`** — Without an environment version, serialized Python UDFs / Pandas UDFs / `mapInPandas` fail if captured objects exceed roughly **1 MB**. |
> | **Bitemporal `AUTO CDC`** | Tracking both business-effective time and system-recorded time | Use `AUTO CDC ... STORED AS BITEMPORAL` with `SEQUENCE BY` (valid/business time) + `SYSTEM SEQUENCE BY` (transaction/system time). | **`[ERROR]`** — Supported by **`AUTO CDC` only**; rejected by `AUTO CDC FROM SNAPSHOT` and snapshot-backfill combos. |
> | **Workspace & File Limits** | Pipeline hits source-file limit during growth | Group source files into **folders** once you approach 100 files. | **`[ERROR]`** — Hard limits: **1,000** concurrent updates/workspace, **1,000** datasets/pipeline, **100** individual source files — or up to **50** file/folder entries referencing up to **1,000** files total. |
> | **Run-As Identity** | Configuring a group as the pipeline's `run_as` identity fails | Use an **account group** assigned to the workspace (or a Service Principal in prod). | **`[ERROR]`** — Workspace-local groups and broad built-in groups (`admins`, `users`, `account users`) cannot be used as a pipeline's run-as identity. |
> | **External Readers & Real-Time Mode** | External engines can't read ST/MV tables, or sub-second latency is required | Enable external access / **UniForm** / managed **Iceberg** tables for outside readers; use **Real-Time Mode** on continuous pipelines for millisecond-range SLOs. | **`[ERROR]` / `[SUBOPTIMAL: Latency]`** — By default, MVs and STs are readable only by Databricks clients. Real-Time Mode builds on continuous mode and requires dedicated compute/flow configuration. |

---

> [!example]- Core Datasets: Streaming Table, Materialized View & Temporary View (SQL & PySpark)
> **Rule of thumb:** Streaming source (`STREAM` / `readStream`) → **Streaming Table**; batch source or aggregations over mutable data → **Materialized View**. Pipeline-private intermediate logic → **Temporary View** (not published to UC).
>
> **SQL:**
> ```sql
> -- 1. Streaming Table (Auto Loader via STREAM read_files)
> -- Trap: read_files defaults to inferColumnTypes=true and useStrictGlobber=true
> CREATE OR REFRESH STREAMING TABLE bronze_orders (
>   COMMENT "Raw incoming orders"
> )
> CLUSTER BY (order_date)
> AS SELECT
>   *,
>   _metadata.file_path AS source_file
> FROM STREAM read_files(
>   '/Volumes/prod/raw/orders',
>   format => 'json',                                -- options: json | csv | parquet | avro | orc | xml | text | binaryFile
>   schemaHints => 'zip STRING, amount DECIMAL(10,2)' -- default read_files(): inferColumnTypes=true, useStrictGlobber=true
> );
>
> -- 2. Temporary View (pipeline-private; never written to Unity Catalog; supports expectations)
> CREATE TEMPORARY VIEW orders_cleaned AS
> SELECT order_id, customer_id, amount, CAST(order_ts AS DATE) AS order_date
> FROM STREAM(bronze_orders)
> WHERE order_id IS NOT NULL;
>
> -- 3. Materialized View (batch read — NO STREAM keyword!)
> -- Handles upstream updates/deletes and aggregations cleanly
> CREATE OR REFRESH MATERIALIZED VIEW gold_daily_revenue
> CLUSTER BY (order_date)
> AS SELECT
>   order_date,
>   COUNT(*) AS order_count,
>   SUM(amount) AS total_revenue
> FROM bronze_orders
> GROUP BY order_date;
>
> -- 4. Private persisted table (materialized internally, hidden from UC catalog)
> CREATE OR REFRESH PRIVATE MATERIALIZED VIEW internal_staging AS
> SELECT * FROM bronze_orders WHERE amount > 0;
> ```
>
> **PySpark (`pyspark.pipelines`):**
> ```python
> from pyspark import pipelines as dp
> from pyspark.sql import functions as F
>
> # 1. Streaming Table (@dp.table with a streaming DataFrame)
> # Defaults omitted: private=False (published to UC), cluster_by_auto=False, table_properties pipelines.reset.allowed='true'
> @dp.table(
>     name="bronze_orders",
>     comment="Raw incoming orders",
>     cluster_by=["order_date"],
> )
> def bronze_orders():
>     return (
>         spark.readStream.format("cloudFiles")
>         .option("cloudFiles.format", "json")
>         .option("cloudFiles.inferColumnTypes", "true")   # default in PySpark: false (all STRING); flipped to true in SQL read_files()
>         .option("cloudFiles.schemaHints", "zip STRING, amount DECIMAL(10,2)")
>         .load("/Volumes/prod/raw/orders")
>         .select("*", F.col("_metadata.file_path").alias("source_file"))
>     )
>
> # 2. Temporary View (pipeline-private; replaces @dlt.view)
> @dp.temporary_view
> def orders_cleaned():
>     return (
>         spark.readStream.table("bronze_orders")
>         .filter(F.col("order_id").isNotNull())
>         .withColumn("order_date", F.to_date("order_ts"))
>     )
>
> # 3. Materialized View (@dp.materialized_view with a batch DataFrame)
> @dp.materialized_view(
>     name="gold_daily_revenue",
>     cluster_by=["order_date"],
> )
> def gold_daily_revenue():
>     return (
>         spark.read.table("bronze_orders")
>         .groupBy("order_date")
>         .agg(
>             F.count("*").alias("order_count"),
>             F.sum("amount").alias("total_revenue"),
>         )
>     )
>
> # 4. Private persisted dataset
> @dp.materialized_view(private=True)
> def internal_staging():
>     return spark.read.table("bronze_orders").filter(F.col("amount") > 0)
> ```

> [!example]- Data Quality Expectations & Quarantine Pattern (SQL & PySpark)
> **Exam traps:**
> - In Python, expectation decorators must sit **after** `@dp.table` / `@dp.materialized_view` / `@dp.temporary_view` and **before** `def`.
> - Expectations can be attached to tables, MVs, **temporary views**, and standard stream-based **`AUTO CDC` target streaming tables** (on the table DDL/definition, never on the flow itself), but **not** to `@dp.append_flow`, sinks, `AUTO CDC FROM SNAPSHOT`, or `REPLACE WHERE` flows.
> - No subqueries, aggregates, or window functions inside an expectation expression.
>
> **SQL:**
> ```sql
> CREATE OR REFRESH STREAMING TABLE silver_orders (
>   -- Default action (no ON VIOLATION clause) = retain row and log violation metric
>   CONSTRAINT valid_zip       EXPECT (length(zip) = 5),
>   CONSTRAINT positive_amount EXPECT (amount > 0)          ON VIOLATION DROP ROW,
>   CONSTRAINT valid_id        EXPECT (order_id IS NOT NULL) ON VIOLATION FAIL UPDATE
> )
> AS SELECT * FROM STREAM(bronze_orders);
> ```
>
> **PySpark:**
> ```python
> from pyspark import pipelines as dp
> from pyspark.sql import functions as F
>
> rules = {
>     "valid_id": "order_id IS NOT NULL",
>     "positive_amount": "amount > 0",
> }
>
> # Single & grouped expectation decorators (placed BELOW @dp.table / @dp.materialized_view)
> @dp.table
> @dp.expect("valid_zip", "length(zip) = 5")       # Retain + log metric
> @dp.expect_all_or_drop(rules)                    # Drop row if ANY rule fails
> # @dp.expect_or_fail("strict_rule", "...")       # Fail pipeline update
> def silver_orders():
>     return spark.readStream.table("bronze_orders")
>
> # Quarantine pattern: split valid vs invalid rows via a shared temporary view
> quarantine_expr = "NOT (order_id IS NOT NULL AND amount > 0)"
>
> @dp.temporary_view
> def orders_tagged():
>     return (
>         spark.readStream.table("bronze_orders")
>         .withColumn("is_quarantined", F.expr(quarantine_expr))
>     )
>
> @dp.table
> def orders_valid():
>     return spark.readStream.table("orders_tagged").filter(~F.col("is_quarantined"))
>
> @dp.table
> def orders_quarantine():
>     return spark.readStream.table("orders_tagged").filter(F.col("is_quarantined"))
> ```

> [!example]- Multiple Append Flows & One-Time Backfills (Instead of `UNION`)
> **Exam traps:**
> - Never `UNION` multiple streaming sources into one streaming table — adding a new source later forces a full refresh. Use separate **Append Flows** instead.
> - Flow names identify streaming checkpoints — **renaming a flow resets its checkpoint**.
> - `INSERT INTO ONCE` / `once=True` runs once and **only** re-runs on a Full Refresh.
>
> **SQL:**
> ```sql
> -- 1. Declare the empty target Streaming Table (put expectations HERE, not on flows)
> CREATE OR REFRESH STREAMING TABLE all_region_orders (
>   CONSTRAINT valid_id EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW
> );
>
> -- 2. Ongoing streaming flows (new regions can be added later WITHOUT a full refresh)
> CREATE FLOW orders_us_flow AS
> INSERT INTO all_region_orders BY NAME
> SELECT * FROM STREAM(bronze_orders_us);
>
> CREATE FLOW orders_eu_flow AS
> INSERT INTO all_region_orders BY NAME
> SELECT * FROM STREAM(bronze_orders_eu);
>
> -- 3. One-time historical backfill (runs once; re-runs only on Full Refresh)
> CREATE FLOW orders_2025_backfill AS
> INSERT INTO ONCE all_region_orders BY NAME
> SELECT * FROM read_files('/Volumes/prod/archive/orders_2025', format => 'parquet');
> ```
>
> **PySpark:**
> ```python
> from pyspark import pipelines as dp
>
> # 1. Declare target Streaming Table (expectations live on the target table)
> dp.create_streaming_table(
>     name="all_region_orders",
>     expect_all_or_drop={"valid_id": "order_id IS NOT NULL"},
> )
>
> # 2. Ongoing append flows (default: once=False; set once=True for one-time historical backfills)
> @dp.append_flow(target="all_region_orders", name="orders_us_flow")
> def orders_us():
>     return spark.readStream.table("bronze_orders_us")
>
> @dp.append_flow(target="all_region_orders", name="orders_eu_flow")
> def orders_eu():
>     return spark.readStream.table("bronze_orders_eu")
>
> # 3. One-time historical backfill (once=True; default: False — re-runs ONLY on Full Refresh)
> @dp.append_flow(target="all_region_orders", name="orders_2025_backfill", once=True)
> def orders_backfill():
>     return spark.read.parquet("/Volumes/prod/archive/orders_2025")
> ```

> [!example]- `AUTO CDC` (SCD Type 1 & 2), `FROM SNAPSHOT` & Explicit Schema
> **Exam traps:**
> - Explicit schema on an SCD Type 2 target **must** include `__START_AT` and `__END_AT`.
> - `APPLY AS TRUNCATE WHEN` / `apply_as_truncates` is supported for **SCD Type 1 only** (not SCD Type 2).
> - Multi-column sequencing uses `SEQUENCE BY STRUCT(col1, col2)` / `sequence_by=F.struct("col1", "col2")`.
> - When feeding Delta CDF into `AUTO CDC`, filter out `_change_type != 'update_preimage'` in an upstream temporary view first.
>
> **SQL:**
> ```sql
> -- Target table
> CREATE OR REFRESH STREAMING TABLE customers_scd2;
>
> -- Streaming CDC feed -> SCD Type 2
> CREATE FLOW customers_cdc_flow AS
> AUTO CDC INTO customers_scd2
> FROM STREAM(raw_customers_cdc)
> KEYS (customer_id)
> IGNORE NULL UPDATES                               -- Optional: preserve existing values on partial updates
> APPLY AS DELETE WHEN operation = 'DELETE'
> -- APPLY AS TRUNCATE WHEN operation = 'TRUNCATE'  -- SCD Type 1 ONLY!
> SEQUENCE BY STRUCT(updated_at, event_seq)         -- Multi-column tie-breaker
> COLUMNS * EXCEPT (operation, _rescued_data)
> STORED AS SCD TYPE 2
> TRACK HISTORY ON (email, tier);                   -- Optional: limit which columns trigger a new SCD2 version
>
> -- Periodic full snapshots (no CDC feed available) -> SCD Type 2
> CREATE OR REFRESH STREAMING TABLE products_scd2;
>
> CREATE FLOW products_snapshot_flow AS
> AUTO CDC INTO products_scd2
> FROM SNAPSHOT (SELECT * FROM raw_products_snapshot)
> KEYS (product_id)
> STORED AS SCD TYPE 2;
> ```
>
> **PySpark:**
> ```python
> from pyspark import pipelines as dp
> from pyspark.sql import functions as F
>
> # Target table (if specifying schema= for SCD Type 2, MUST include __START_AT and __END_AT)
> dp.create_streaming_table("customers_scd2")
>
> # Streaming CDC feed -> SCD Type 2 (replaces legacy dlt.apply_changes)
> dp.create_auto_cdc_flow(
>     target="customers_scd2",
>     source="raw_customers_cdc",
>     keys=["customer_id"],
>     sequence_by=F.struct("updated_at", "event_seq"),
>     ignore_null_updates=True,                            # default: False; True preserves existing non-null values on partial updates
>     apply_as_deletes=F.expr("operation = 'DELETE'"),
>     # apply_as_truncates=F.expr("operation = 'TRUNCATE'"),  # SCD Type 1 ONLY!
>     except_column_list=["operation", "_rescued_data"],
>     stored_as_scd_type="2",                              # options: "1" | "2" (default: "1")
>     # Provide AT MOST ONE of the two below — both together throws a validation [ERROR]! (SCD Type 2 ONLY!)
>     # track_history_column_list=["email", "tier"],        # only changes in these cols trigger a new SCD2 version
>     track_history_except_column_list=["city"],            # all cols EXCEPT these trigger a new SCD2 version (default: track all)
> )
>
> # Periodic full snapshots -> SCD Type 2 (replaces legacy dlt.apply_changes_from_snapshot)
> # source= accepts EITHER a table/view string name OR a Python callable returning (df, version) | None
> dp.create_streaming_table("products_scd2")
>
> dp.create_auto_cdc_from_snapshot_flow(
>     target="products_scd2",
>     source="raw_products_snapshot",
>     keys=["product_id"],
>     stored_as_scd_type="2",
> )
>
> # Callable mode: process ordered historical file snapshots until returning None
> def next_snapshot_and_version(latest_snapshot_version):
>     next_ver = 1 if latest_snapshot_version is None else latest_snapshot_version + 1
>     path = f"/Volumes/prod/raw/snapshots/v{next_ver}"
>     if not snapshot_exists(path):
>         return None                                      # signals no more snapshots to process
>     return (spark.read.parquet(path), next_ver)
>
> dp.create_auto_cdc_from_snapshot_flow(
>     target="products_scd2",
>     source=next_snapshot_and_version,
>     keys=["product_id"],
>     stored_as_scd_type="2",
>     # once=True                                          # optional one-time backfill (SCD1 only w/ ongoing AUTO CDC)
>     # depends_on=["init_flow"],                          # optional (Preview) predecessor flow name for staged ordering
> )
> ```
>
> **Explicit Schema + `create_auto_cdc_flow`:**
> ```python
> from pyspark import pipelines as dp
> from pyspark.sql import functions as F
>
> # 1. Source streaming CDC feed (e.g., Auto Loader reading JSON CDC events)
> @dp.temporary_view
> def raw_customers_cdc():
>     return (
>         spark.readStream
>         .format("cloudFiles")
>         .option("cloudFiles.format", "json")
>         .option("cloudFiles.inferColumnTypes", "true")   # default in PySpark: false (all STRING); flipped to true in SQL read_files()
>         .load("/Volumes/prod/raw/customers_cdc/")
>     )
>
> # 2. Target Streaming Table with an EXPLICIT schema
> # CRITICAL: __START_AT and __END_AT MUST be included and match sequence_by's type (TIMESTAMP).
> target_schema = """
>   customer_id INT,
>   name STRING,
>   email STRING,
>   tier STRING,
>   updated_at TIMESTAMP,
>   __START_AT TIMESTAMP,
>   __END_AT TIMESTAMP
> """
>
> dp.create_streaming_table(
>     name="customers_scd2",
>     comment="SCD Type 2 customer dimension",
>     schema=target_schema,
>     cluster_by=["customer_id"],
> )
>
> # 3. AUTO CDC flow writing SCD Type 2 history into the target
> dp.create_auto_cdc_flow(
>     target="customers_scd2",
>     source="raw_customers_cdc",
>     keys=["customer_id"],
>     sequence_by=F.col("updated_at"),                   # TIMESTAMP -> matches __START_AT / __END_AT; NULL values throw [ERROR]!
>     apply_as_deletes=F.expr("operation = 'DELETE'"),
>     except_column_list=["operation", "_rescued_data"], # Omitted from target_schema above
>     stored_as_scd_type="2",                            # default: "1"; options: "1" | "2"
>     # ignore_null_updates=False                        # default: False (NULLs overwrite existing values!)
>     # once=False                                       # default: False (continuous/incremental)
>     track_history_column_list=["email", "tier"],       # default: track ALL cols; mutually exclusive w/ track_history_except_column_list
> )
> ```
>
> **UniForm Iceberg `AUTO CDC` Target & `REPLACE WHERE` Flow (SQL):**
> ```sql
> -- Pattern A: Iceberg-readable AUTO CDC target (Delta ST + UniForm; native USING ICEBERG rejects AUTO CDC!)
> CREATE OR REFRESH STREAMING TABLE customers_scd2_iceberg
> TBLPROPERTIES (
>   'delta.enableIcebergCompatV3' = 'true',              -- or V2 + 'delta.columnMapping.mode' = 'name' (mutually exclusive!)
>   'delta.universalFormat.enabledFormats' = 'iceberg'   -- asynchronously emits Iceberg metadata for external REST readers
> );
>
> -- Pattern B: Batch rolling-slice overwrite (cannot combine w/ AUTO CDC, append_flow, or expectations!)
> CREATE OR REFRESH STREAMING TABLE daily_sales_window;
>
> CREATE FLOW refresh_last_7_days AS
> INSERT INTO daily_sales_window BY NAME
> REPLACE WHERE order_date >= current_date() - INTERVAL 7 DAYS
> SELECT * FROM silver_orders
> WHERE order_date >= current_date() - INTERVAL 7 DAYS;
> ```

> [!example]- Python-Only Patterns: External Sinks, `foreach_batch_sink` & Metaprogramming Loops
> Sinks (`create_sink`, `foreach_batch_sink`, `foreach_sink`) are **Python-only** (not available in SQL), accept **streaming queries only** via `append_flow` or `update_flow`, do **not** support expectations, and are **not** cleaned up on a Full Refresh.
>
> ```python
> from pyspark import pipelines as dp
> from pyspark.sql import functions as F
>
> # Pattern A: Native Kafka sink (must serialize payload into a `value` column)
> dp.create_sink(
>     name="orders_kafka_sink",
>     format="kafka",
>     options={
>         "kafka.bootstrap.servers": "broker1:9092",
>         "topic": "orders_processed",
>     },
> )
>
> @dp.append_flow(target="orders_kafka_sink")
> def publish_to_kafka():
>     return (
>         spark.readStream.table("silver_orders")
>         .select(
>             F.col("order_id").cast("string").alias("key"),
>             F.to_json(F.struct("*")).alias("value"),
>         )
>     )
>
> # Pattern B: Custom foreach_batch_sink (e.g., external API or custom multi-target logic)
> # Trap: Full Refresh resets batch_id to 0 — rotate txnAppId if writing to Delta!
> @dp.foreach_batch_sink(name="custom_audit_sink")
> def write_audit(batch_df, batch_id):
>     (
>         batch_df.write.format("delta").mode("append")
>         .option("txnAppId", "orders_audit_sink_v1")
>         .option("txnVersion", batch_id)
>         .saveAsTable("prod.external_audit.orders_log")
>     )
>
> @dp.append_flow(target="custom_audit_sink")
> def feed_audit_sink():
>     return spark.readStream.table("silver_orders")
> ```
>
> **Metaprogramming Loop (Closure Trap) + Pipeline Config:**
> ```python
> from pyspark import pipelines as dp
>
> # Read pipeline configuration key (in SQL, use ${startDate} string interpolation)
> start_date = spark.conf.get("startDate")
>
> # CORRECT: wrap @dp.materialized_view inside a factory function so each loop
> # iteration captures its own `region_name` instead of all tables binding to the last one!
> def register_region_mv(region_name: str):
>     @dp.materialized_view(name=f"gold_orders_{region_name}")
>     def _mv():
>         return (
>             spark.read.table("silver_orders")
>             .filter(f"region = '{region_name}' AND order_date >= '{start_date}'")
>         )
>
> for region in ["us", "eu", "apac"]:
>     register_region_mv(region)
> ```

> [!question]- Spot the Bug / Quick Self-Check
> 1. An engineer writes `spark.read.table("bronze").count()` and `df.write.saveAsTable(...)` inside an `@dp.table` function. Why does it break?
> 2. A developer runs `CREATE MATERIALIZED VIEW mv_orders AS SELECT * FROM STREAM(bronze_orders)` and tries to run `SELECT * FROM mv_orders VERSION AS OF 3` later. List both bugs.
> 3. An engineer places expectations on an `AUTO CDC FROM SNAPSHOT` target table and on a `create_auto_cdc_flow()` call (passing *both* `track_history_column_list` and `track_history_except_column_list`), then reads an `AUTO CDC` target downstream with plain `spark.readStream.table(...)`. Why does each fail?
> 4. A pipeline defines `CREATE FLOW ... AUTO CDC INTO customers_scd2 ... APPLY AS TRUNCATE WHEN op = 'TRUNCATE' STORED AS SCD TYPE 2` and omits `__START_AT`/`__END_AT` from an explicit `target_schema`. List both bugs.
> 5. A new Unity Catalog pipeline still references `LIVE.bronze_orders` and converts a Streaming Table to a Materialized View in place via Full Refresh. What happens?
>
> > [!success]- Reveal Fixes
> > 1. **`[ERROR]`** — Never call Spark actions (`collect()`, `count()`, `toPandas()`) or writers (`save()`, `saveAsTable()`, `start()`, `toTable()`) inside dataset functions — pipeline code runs multiple times during planning. Return an unexecuted lazy DataFrame instead.
> > 2. **`[ERROR]`** — Materialized Views cannot use `STREAM(...)` (batch reads only), and Delta Lake time travel (`VERSION AS OF` / `TIMESTAMP AS OF`) is supported on **Streaming Tables**, not MVs.
> > 3. **`[ERROR]`** — Standard stream-based **`AUTO CDC` target streaming tables DO support expectations** (on `CREATE OR REFRESH STREAMING TABLE` / `dp.create_streaming_table`), whereas **`AUTO CDC FROM SNAPSHOT`**, **`REPLACE WHERE` flows**, and **sinks** do **not** (filter/validate upstream instead). `track_history_column_list` and `track_history_except_column_list` are **mutually exclusive** (and SCD Type 2 only). Downstream `spark.readStream` on an `AUTO CDC` target fails on `UPDATE`/`DELETE` commits — set `skipChangeCommits=True` or read with a **Materialized View**.
> > 4. **`[ERROR]`** — `APPLY AS TRUNCATE WHEN` / `apply_as_truncates` is supported for **SCD Type 1 only**, and explicit SCD Type 2 schemas **must** include `__START_AT` and `__END_AT` matching `sequence_by`'s type.
> > 5. **`[SILENT BUG]` / `[ERROR]`** — `LIVE.` is legacy syntax silently ignored in default UC publishing mode (reference tables by name or 3-level UC name). You **cannot** convert ST ↔ MV in place even with Full Refresh — drop the table or rename the dataset.

## Sources

1. [The AUTO CDC APIs: Simplify change data capture with pipelines](https://docs.databricks.com/aws/en/ldp/cdc)
2. [Lakeflow pipelines Python language reference](https://docs.databricks.com/aws/en/ldp/developer/python-ref)
3. [CREATE TEMPORARY VIEW (pipelines)](https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-create-temporary-view)
4. [Expectations | Databricks](https://docs.databricks.com/gcp/en/ldp/developer/ldp-python-ref-expectations)
5. [Use flows in Lakeflow pipelines](https://docs.databricks.com/aws/en/ldp/flow-examples)
6. [Sinks in Lakeflow pipelines](https://docs.databricks.com/aws/en/ldp/concepts/sinks)
7. [Databricks Lakeflow Declarative Pipelines Demo with SQL and PySpark (YouTube)](https://www.youtube.com/watch?v=HkScZkxHIns)
