---
exam_sections: [5, 9]
priority: 1
status: complete
tags: [databricks, de-pro, delta-lake, optimization, liquid-clustering, deletion-vectors, caching, cdf, query-profile]
---

# Delta Optimization, Caching & Query Profile

## Universal Rules (Memorize First)

1. **Zero-Ops Modern Layout Default:** Unity Catalog **managed** tables + **Predictive Optimization** + **Liquid Clustering** (`CLUSTER BY` or `CLUSTER BY AUTO`) eliminate manual `OPTIMIZE`, `VACUUM`, `ANALYZE`, and Z-ORDER maintenance.
2. **Deletion Vectors Kill Write Amplification:** On frequent small `MERGE`/`UPDATE`/`DELETE` tables, enable Deletion Vectors so modified rows are flagged in lightweight bitmap files instead of rewriting entire Parquet files. Physical removal requires `OPTIMIZE` or `REORG TABLE ... APPLY (PURGE)` followed by `VACUUM`.
3. **3-Layer Caching Hierarchy:** **Databricks Disk Cache** (automatic NVMe SSD, outside JVM, Classic & managed automatically on Serverless) ≠ **Spark Cache** (`df.cache()`, JVM heap, `CACHE TABLE` fails on Serverless) ≠ **Query Result Cache** (automatic SQL result sets; Serverless **Remote QRC** survives warehouse stop/start).
4. **Liquid Clustering Hard Limits:** Max **4** clustering keys (prefer 1–2 under 10 TB); keys must have data-skipping stats (default: first **32 columns**); altering keys clusters only *new* writes until you run `OPTIMIZE <table> FULL`.
5. **Query Profile Triage Order:** **Data Skipping / DFP** (files pruned %) → **Join Strategy** (`BroadcastHashJoin` vs. `SortMergeJoin`) → **Shuffle Spill / Skew** (AQE, partition sizing) → **Photon Fallback** (Python/Scala UDFs dropping to JVM).

---

## Tier 1: Must Know

### Decision Matrix A: Liquid Clustering vs. Partitioning + Z-ORDER

| Criterion | Liquid Clustering (`CLUSTER BY` / `CLUSTER BY AUTO`) | Hive Partitioning (`PARTITIONED BY`) + `ZORDER BY` |
| :--- | :--- | :--- |
| **Table size & cardinality** | Works at **any** size and high/low cardinality (handles skewed keys cleanly) | Partitioning only safe on huge tables with coarse low-cardinality keys (e.g., `date` on multi-TB); high cardinality creates tiny files |
| **Changing filter keys** | `ALTER TABLE ... CLUSTER BY (...)` — **no** historical rewrite required (`OPTIMIZE FULL` optional) | Must rewrite the **entire table** to change partition columns |
| **Incremental clustering** | `OPTIMIZE` clusters only newly written/modified data (skips already-clustered files) | `ZORDER BY` rewrites whole partitions every run |
| **Concurrent writes** | Row-level concurrency friendly with Deletion Vectors | Higher write-conflict risk during partition-level `OPTIMIZE` / `MERGE` |
| **Iceberg interoperability** | Required for pipeline-managed Iceberg tables | Hive `partition_cols` unsupported in managed Iceberg pipelines |

### Decision Matrix B: Caching Layers Compared

| Layer | What Is Cached | Scope & Location | Control | Serverless Behavior | Best Exam Use Case |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Databricks Disk Cache** *(formerly Delta / DBIO Cache)* | Raw remote Parquet/Delta data files in fast intermediate format | Node/cluster NVMe SSD (outside JVM heap) | **Automatic** | Managed automatically (do not set low-level cache configs) | Repeated reads of the same underlying table files across queries/jobs |
| **Apache Spark Cache** *(`df.cache()`, `persist()`, `CACHE TABLE`)* | Evaluated DataFrames/RDDs | Application-scoped JVM executor heap (+ optional disk) | **Manual** | `CACHE TABLE` is **`[ERROR]`**; `CACHE SELECT` is ignored; session-private DF cache exists | Reusing intermediate DF multiple times inside the *same* Classic Spark job |
| **Query Result Cache** *(Local & Remote QRC)* | Final SQL query result rows | Local (warehouse memory) or **Remote** (shared workspace cloud storage) | **Automatic** | **Remote QRC** persists even across Serverless warehouse auto-stop/start | Identical repeated BI/SQL queries needing instant sub-second responses |

### Core Exam Traps

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Predictive Optimization** | Enabling on external tables or expecting manual `OPTIMIZE`/`VACUUM` | Use **UC managed** tables with `ENABLE PREDICTIVE OPTIMIZATION` (`ENABLE` / `DISABLE` / `INHERIT` at catalog, schema, or table level) | **`[SUBOPTIMAL: Ops / Full Scan]`** — PO runs **only** on UC **managed** tables; silently skipped on external tables. Automates `COMPACTION`, `VACUUM`, `ANALYZE`, `CLUSTERING`, and `AUTO_CLUSTERING_COLUMN_SELECTION`. |
| **`CLUSTER BY AUTO`** | Using `CLUSTER BY AUTO` on external tables, old DBR, or without PO | UC managed table + Predictive Optimization enabled + **DBR 15.4 LTS+** | **`[ERROR]` / `[SUBOPTIMAL]`** — Requires UC managed tables + PO to inspect historical query patterns and automatically pick/evolve clustering keys. |
| **Liquid Clustering Limits** | >4 clustering keys, mixing `PARTITIONED BY` + `CLUSTER BY`, or clustering on col #35+ | Keep **≤ 4 keys** (1–2 if <10 TB); never combine with `PARTITIONED BY`; raise `delta.dataSkippingNumIndexedCols` (or enable PO) if key is past col 32 | **`[ERROR]`** (>4 keys or mixed w/ `PARTITIONED BY`). **`[SUBOPTIMAL: Full Scan]`** if clustering key lacks min/max stats (default stats cover only the **first 32 columns**). |
| **Altering Clustering Keys** | Expecting `OPTIMIZE tbl` after `ALTER TABLE tbl CLUSTER BY (new_col)` to re-cluster old files | Run `OPTIMIZE tbl FULL;` (DBR 16.0+) when historical data must immediately match the new keys | **`[SUBOPTIMAL: Full Scan]`** — Standard `OPTIMIZE` only clusters new/unclustered data and skips previously clustered historical files. |
| **Deletion Vectors (DVs)** | Frequent small `MERGE`/`UPDATE`/`DELETE` rewriting whole Parquet files, or old external readers failing | Enable `'delta.enableDeletionVectors' = 'true'`; run `OPTIMIZE` or `REORG TABLE ... APPLY (PURGE)` + `VACUUM` to physically erase | **`[SUBOPTIMAL: Write Amp]`** when disabled (every tiny update rewrites full files). **`[ERROR]`** for legacy external readers (upgrades `minReaderVersion`/`minWriterVersion`). Soft-deleted rows remain on disk until purge + `VACUUM`. |
| **Row-Level Concurrency & Isolation** | Concurrent `MERGE`/`UPDATE`/`DELETE`/`OPTIMIZE` jobs throwing `ConcurrentAppendException` / `MetadataChangedException` | Enable **Deletion Vectors + Liquid Clustering** (unpartitioned) for **row-level concurrency**; keep default `WriteSerializable` isolation unless strict `Serializable` is required | **`[ERROR]`** — Classic file-level optimistic concurrency fails when two writers touch the same Parquet file. **DVs + Liquid Clustering** let concurrent non-conflicting row edits commit cleanly without Hive partitioning. |
| **Caching Traps** | Calling `CACHE TABLE` on Serverless, caching a static lookup DF in a stream, or expecting QRC on `current_timestamp()` | Remove `CACHE TABLE` on Serverless; never `.cache()` static Delta dims in streams; keep SQL deterministic for QRC | **`[ERROR]`** (`CACHE TABLE` on Serverless). **`[SILENT BUG]`** (`.cache()` on static Delta dim serves stale rows forever in streaming). **`[SUBOPTIMAL: Latency]`** (non-deterministic funcs like `rand()` / `current_timestamp()` or table writes invalidate QRC). |
| **Change Data Feed (CDF)** | Reading historical commits before CDF was enabled, keeping `update_preimage`, or spanning schema changes | Enable `'delta.enableChangeDataFeed' = 'true'` early; filter `_change_type != 'update_preimage'`; split reads across non-additive schema changes | **`[SILENT BUG]`** (keeping `update_preimage` emits stale pre-update rows). **`[ERROR]`** (CDF cannot span non-additive column drops/renames/type changes, and only captures commits *after* enabling). `VACUUM` purges old CDF files. |
| **Query Profile Bottlenecks** | Low % files pruned, unexpected `SortMergeJoin`, disk spill, or low Photon task % | Fix sargable filters & clustering; raise `autoBroadcastJoinThreshold` / add `BROADCAST` hint; enable AQE + tune memory/skew; replace Python/Scala UDFs with built-in SQL | **`[SUBOPTIMAL: Full Scan]`** (non-sargable filter like `YEAR(ts)=2026`). **`[SUBOPTIMAL: Shuffle]`** (`SortMergeJoin` on small dim). **`[SUBOPTIMAL: Memory / Spill]`** (skew or under-sized executors). **`[SUBOPTIMAL: Cost + Latency]`** (JVM Photon fallback). |

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Dynamic File Pruning (DFP)** | Star-schema join scans the entire fact table even though the dimension filter matches 1% of rows | Filter dimension table on selective predicate; join on clustered/partitioned key with DFP enabled (default on) | **`[SUBOPTIMAL: Full Scan]`** — DFP passes runtime dim keys back to skip irrelevant fact files; breaks if join key is wrapped in a function or type-cast mismatch. |
| **Adaptive Query Execution (AQE)** | Hardcoding `spark.sql.shuffle.partitions = 200` for varying batch sizes or skewed keys | Leave AQE enabled (default) and use `spark.sql.shuffle.partitions = 'auto'` (on Databricks SQL / Photon / modern DBR) | **`[SUBOPTIMAL: Shuffle / Spill]`** — AQE dynamically switches joins to `BroadcastHashJoin`, coalesces tiny post-shuffle partitions, and splits skewed partitions at runtime. |
| **`OPTIMIZE` vs. `VACUUM` Safety** | Running `VACUUM tbl RETAIN 0 HOURS` right after `MERGE` | Keep default `delta.deletedFileRetentionDuration = '7 days'` (`168 hours`); `OPTIMIZE` is safe for active streams (`dataChange=false`) | **`[ERROR]`** (`RETAIN 0 HOURS` is blocked by safety check by default) and **`[SILENT BUG]` / Data Loss** (breaks active concurrent writes and time travel if safety check is bypassed). |
| **Table Statistics (`ANALYZE`)** | CBO picks a bad join order or fails to broadcast a filtered table | `ANALYZE TABLE tbl COMPUTE STATISTICS FOR ALL COLUMNS;` (or rely on Predictive Optimization for UC managed tables) | **`[SUBOPTIMAL: Shuffle]`** — Missing column stats prevent Catalyst from accurately estimating post-filter row counts and sizes. |
| **File Sizing Properties** | Huge 1 GB files slowing frequent `MERGE`s or thousands of tiny files slowing reads | `'delta.tuneFileSizesForRewrites' = 'true'` for merge-heavy Silver tables; `OPTIMIZE` for Gold read tables | **`[SUBOPTIMAL: Write Amp / Small Files]`** — Rewrite-heavy tables prefer smaller target files (avoiding giant file rewrites); read-heavy Gold tables prefer larger balanced files. |
| **Automatic CDF** | Legacy CDF overhead vs. Row Tracking on newer runtimes | Set `'delta.enableRowTracking' = 'true'` on DBR 19+ / Serverless | **`[SUBOPTIMAL: Write Amp]`** — Legacy CDF writes extra `_change_data` files for updates/deletes; Row Tracking enables Automatic CDF (and Serverless MV incremental refresh). |

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **Protocol Upgrades & Feature Removal** | Enabling Deletion Vectors / Liquid Clustering upgrades `minReaderVersion=3, minWriterVersion=7` | Check external reader compatibility before enabling; use `ALTER TABLE ... DROP FEATURE` only when supported | Older Spark/Presto/Trino clients without Delta reader v3 fail with **`[ERROR]`** unsupported protocol version. |
> | **Non-Sargable Predicates** | `WHERE YEAR(order_ts) = 2026` or `WHERE CAST(id AS STRING) = '42'` | Rewrite as `WHERE order_ts >= '2026-01-01' AND order_ts < '2027-01-01'` | Wrapping a clustered/stats column in a function prevents min/max file skipping (`[SUBOPTIMAL: Full Scan]`). |
> | **Bloom Filter Indexes** | Point lookups (`WHERE email = '...'`) on high-cardinality non-clustered column | `CREATE BLOOMFILTER INDEX ON TABLE tbl FOR COLUMNS(email OPTIONS (fpp=0.1, numItems=50000000));` | Trades extra write cost & index storage for faster skipping on rare equality lookups where clustering slots (max 4) are already taken. |
> | **Auditing Cache Hits in SQL** | Verifying whether a query hit disk cache or result cache | Query `system.query.history` (`read_io_cache_percent`, `cache_origin_statement_id != statement_id`) | See [[01 - System Tables]] — `cache_origin_statement_id` differs from `statement_id` when served from Query Result Cache. |

---

> [!example]- UC Managed Table + Predictive Optimization + Liquid Clustering + DVs + Purge
> ```sql
> -- 1. Enable Predictive Optimization at schema/catalog level (UC MANAGED tables only)
> -- Possible values: ENABLE | DISABLE | INHERIT (default: INHERIT from parent container)
> ALTER SCHEMA prod.silver ENABLE PREDICTIVE OPTIMIZATION;
>
> -- 2. Create UC Managed table with Liquid Clustering + Deletion Vectors + Rewrite Tuning
> CREATE TABLE prod.silver.orders (
>   order_id BIGINT,
>   customer_id BIGINT,
>   order_date DATE,
>   updated_at TIMESTAMP,
>   amount DECIMAL(10, 2)
> )
> USING DELTA                                      -- default on Databricks; explicit for clarity
> CLUSTER BY (order_date, customer_id)             -- max 4 cols (1-2 if <10 TB); OR use CLUSTER BY AUTO (needs PO + DBR 15.4+)
> TBLPROPERTIES (
>   'delta.enableDeletionVectors' = 'true',        -- default: true on newer DBR; options: true|false; prevents full-file rewrites on small MERGE/DELETE
>   'delta.enableRowTracking' = 'true',            -- options: true|false; enables Serverless MV incremental refresh & Automatic CDF
>   'delta.tuneFileSizesForRewrites' = 'true',     -- default: auto/false; options: true|false; favors smaller files for merge-heavy tables
>   'delta.dataSkippingNumIndexedCols' = '32',     -- default: 32; increase if a clustering/filter column sits past col 32 (or -1 for all)
>   'delta.deletedFileRetentionDuration' = '7 days' -- default: '7 days' (168h); min safe window for time travel & concurrent writers
> );
>
> -- 3. Evolve clustering keys without rewriting history; run FULL only when old files need immediate re-clustering
> ALTER TABLE prod.silver.orders CLUSTER BY AUTO;  -- requires UC managed + PO + DBR 15.4 LTS+
> OPTIMIZE prod.silver.orders;                     -- incremental; sets dataChange=false (safe for downstream Delta streams)
> OPTIMIZE prod.silver.orders FULL;                -- DBR 16.0+; forces full re-clustering of ALL existing historical data
>
> -- 4. Physically strip soft-deleted rows (from Deletion Vectors / DROP COLUMN), then clean stale files
> REORG TABLE prod.silver.orders APPLY (PURGE);    -- rewrites Parquet files containing DV-deleted rows (needed for GDPR hard purge)
> VACUUM prod.silver.orders RETAIN 168 HOURS;      -- default: 168h (7 days); do NOT set 0h on active tables
> ```

> [!example]- Batch & Streaming Change Data Feed (CDF)
> ```sql
> -- Enable legacy CDF (captures commits AFTER enabling only; does not backfill prior history)
> ALTER TABLE prod.silver.accounts
> SET TBLPROPERTIES (
>   'delta.enableChangeDataFeed' = 'true'          -- default: false; options: true|false; emits insert/update_preimage/update_postimage/delete
> );
>
> -- Batch incremental diff between versions 10 and 15 (cannot span non-additive schema changes)
> SELECT *
> FROM table_changes('prod.silver.accounts', 10, 15)  -- args: (table_name, start_version[, end_version]) or timestamps
> WHERE _change_type != 'update_preimage';            -- CRITICAL: drop stale pre-update images before downstream upserts
> ```
>
> ```python
> # Equivalent PySpark batch CDF read (for streaming CDF + AUTO CDC, see [[02 - Structured Streaming]])
> cdf_batch_df = (
>     spark.read
>     .option("readChangeFeed", "true")            # default: false; options: true|false
>     .option("startingVersion", 10)               # or startingTimestamp="2026-12-01" (mutually exclusive)
>     .option("endingVersion", 15)                 # optional upper bound; omit to read through latest commit
>     .table("prod.silver.accounts")
> )
> ```

> [!example]- Query Profile Fixes: Sargable Filter, Broadcast Hint & AQE Tuning
> ```sql
> -- BAD: non-sargable function breaks min/max file skipping -> [SUBOPTIMAL: Full Scan]
> SELECT * FROM prod.silver.orders WHERE YEAR(order_date) = 2026;
>
> -- GOOD: range predicate enables Liquid Clustering / file-level data skipping
> SELECT /*+ BROADCAST(d) */                     -- hint forces BroadcastHashJoin when optimizer underestimates filtered dim size
>   o.order_id, d.region
> FROM prod.silver.orders o
> JOIN prod.dim.customers d ON o.customer_id = d.customer_id
> WHERE o.order_date >= DATE '2026-01-01'
>   AND o.order_date <  DATE '2027-01-01';
> ```
>
> ```python
> # AQE & shuffle tuning (Classic compute; Serverless manages these automatically)
> spark.conf.set("spark.sql.adaptive.enabled", "true")                # default: true; enables dynamic join/coalesce/skew fixes
> spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")       # default: true; splits skewed shuffle partitions at runtime
> spark.conf.set("spark.sql.shuffle.partitions", "auto")              # options: integer (default 200 in OSS) or "auto" (Databricks)
> spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "30m")       # default: 10m (10 MB); -1 disables automatic broadcast joins
> ```

> [!question]- Spot the Bug / Quick Self-Check (Multi-Topic Scenarios)
> 1. **Write-Amp + External Reader Trade-Off:** A 5 TB table receives hourly small `MERGE`s (0.2% of rows). To eliminate full-file rewrites, the team enables `'delta.enableDeletionVectors' = 'true'`. What happens to (a) merge duration, (b) physical disk space for deleted rows, and (c) a legacy external Spark reader stuck on Delta reader v1?
> 2. **Liquid Clustering + Column #45 + Key Evolution:** A 40 TB wide table (80 columns) is altered with `ALTER TABLE t CLUSTER BY (region, product_id, store_id, event_date, tenant_id)` (5 cols), and after removing one key so `tenant_id` (col #45) is included, the team runs plain `OPTIMIZE t`. Identify **all three** issues.
> 3. **Serverless Caching + Photon Fallback:** A team migrates a job to **Serverless compute**, adds `CACHE TABLE dim_customers;` inside SQL, and calls a classic row-by-row Python UDF in the join filter. Looking at the Query Profile, what fails outright and why do costs jump despite using Photon?
> 4. **Predictive Optimization Scope:** An admin runs `ALTER CATALOG analytics ENABLE PREDICTIVE OPTIMIZATION;`. The catalog holds 50 UC **managed** tables and 20 **external** Delta tables. Which tables get auto-`OPTIMIZE` / `VACUUM` / `CLUSTER BY AUTO`, and what happens on the remaining tables?
> 5. **CDF + `VACUUM` Retention + Schema Evolution:** A downstream billing job reads `table_changes('prod.silver.orders', 100, 150)` once a week, forgets to filter `_change_type`, spans a column rename at version 125, and the upstream table runs `VACUUM RETAIN 24 HOURS` (safety check disabled). Identify all three failure modes.
>
> > [!success]- Reveal Fixes
> > 1. **(a)** Merge duration drops sharply (writes bitmap DVs instead of rewriting full Parquet files). **(b)** Deleted rows remain physically in Parquet until `OPTIMIZE` or `REORG TABLE ... APPLY (PURGE)` + `VACUUM`. **(c) `[ERROR]`** — Legacy Delta reader v1 fails due to the upgraded table protocol (`minReaderVersion`/`minWriterVersion`).
> > 2. **(1) `[ERROR]`** — Max **4** clustering keys (5 fails). **(2) `[SUBOPTIMAL: Full Scan]`** — Default data-skipping stats cover only the first **32 columns**; `tenant_id` (col #45) needs `delta.dataSkippingNumIndexedCols` raised (or PO). **(3) `[SUBOPTIMAL: Full Scan]`** — Plain `OPTIMIZE t` does *not* re-cluster historical files after altering keys; run `OPTIMIZE t FULL`.
> > 3. **`[ERROR]`** — `CACHE TABLE` is incompatible on Serverless (remove it; Serverless uses automatic disk cache + Remote QRC). **`[SUBOPTIMAL: Cost + Latency]`** — The Python UDF triggers a **Photon → JVM fallback**, paying Photon DBU rates without vectorized execution.
> > 4. Only the **50 UC managed tables** receive Predictive Optimization (`COMPACTION`, `VACUUM`, `ANALYZE`, `CLUSTER BY AUTO`). The **20 external tables** are silently skipped (**`[SUBOPTIMAL: Ops]`**) and must be maintained manually or converted to UC managed.
> > 5. **(1) `[SILENT BUG]`** — Keeping `update_preimage` double-emits stale pre-update values. **(2) `[ERROR]`** — CDF cannot span non-additive schema changes like column renames (split the read across version 125). **(3) `[ERROR]` / Data Loss** — Aggressive `24h` `VACUUM` purges CDF/data files needed by a weekly reader before it runs.

## Sources

1. [Predictive optimization for Unity Catalog managed tables](https://docs.databricks.com/aws/en/optimizations/predictive-optimization)
2. [Use liquid clustering for Delta tables](https://docs.databricks.com/aws/en/delta/clustering)
3. [Deletion vectors in Databricks](https://docs.databricks.com/aws/en/delta/deletion-vectors)
4. [Query profile & caching in Databricks](https://docs.databricks.com/aws/en/sql/user/queries/query-profile)
5. [Change Data Feed](https://docs.databricks.com/aws/en/delta/delta-change-data-feed)
6. Internal links: [[02 - Structured Streaming]] · [[01 - System Tables]] · [[04 - Data Modeling & Metric Views]]
