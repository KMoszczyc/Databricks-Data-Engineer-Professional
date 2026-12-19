---
exam_sections: [1, 2]
priority: 1
status: complete
tags: [databricks, de-pro, auto-loader, cloudfiles, ingestion]
---

# Auto Loader

*Note: Some defaults (such as incremental listing, File Events defaults, and automatic type widening) vary by Databricks Runtime version and whether you use PySpark `cloudFiles` or SQL `read_files()`.*

## Universal Rules (Memorize First)

1. **PySpark `cloudFiles` vs. SQL `read_files()` Flipped Defaults:** In PySpark, `inferColumnTypes` defaults to **`false`** (JSON/CSV arrive as `STRING`) and `useStrictGlobber` is off. SQL `read_files()` flips **both** defaults to **`true`**.
2. **Always Use the `cloudFiles.` Prefix:** Auto Loader-specific options (`cloudFiles.maxFilesPerTrigger`, `cloudFiles.maxBytesPerTrigger`, `cloudFiles.schemaLocation`, `cloudFiles.schemaEvolutionMode`) require the `cloudFiles.` prefix — omitting it silently ignores or errors.
3. **Checkpoint & Schema Hygiene:** Keep both `checkpointLocation` and `cloudFiles.schemaLocation` in a Unity Catalog Volume **without** object lifecycle/TTL deletion rules. Changing `includeExistingFiles` after checkpoint creation does nothing.
4. **File Discovery Hierarchy:** **Managed File Events** (default / scale) → **Classic File Notifications** (ultra-low latency + `backfillInterval` safety net) → **Directory Listing** (small folders / one-off backfill / strict IAM). Incremental listing is deprecated.
5. **Auto Loader vs. `COPY INTO`:** Default to **Auto Loader** for cloud object storage — it scales to millions/billions of files via RocksDB state, evolves schemas, and supports `_rescued_data`. Legacy `COPY INTO` is SQL-only for small file counts and has **no** `_rescued_data`.

---

## Tier 1: Must Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Schema Inference** | JSON/CSV columns all arrive as `STRING` (or wrong inferred types) | `.option("cloudFiles.inferColumnTypes", "true")`<br>`.option("cloudFiles.schemaLocation", s_loc)`<br>`.option("cloudFiles.schemaHints", "zip STRING, amt DECIMAL(10,2)")` | **`[SILENT BUG]`** — In PySpark `cloudFiles`, JSON/CSV infer as `STRING` by default (`inferColumnTypes=false`) after sampling the first **50 GB or 1,000 files** (whichever hits first). CSV assumes `header=true`. `schemaHints` instructs the reader rather than casting — type mismatches go to `_rescued_data`. |
| **Schema Evolution** | Stream fails with `UnknownFieldException` on new columns | **Auto-evolve:** `cloudFiles.schemaEvolutionMode="addNewColumns"` + Job retries + `.option("mergeSchema", "true")` on Delta sink<br>**No failures:** `schemaEvolutionMode="rescue"`<br>**Strict:** `schemaEvolutionMode="failOnNewColumns"`<br>**Widen types:** `schemaEvolutionMode="addNewColumnsWithTypeWidening"` + `'delta.enableTypeWidening' = 'true'` | **`[ERROR]`** — `addNewColumns` (default when no `.schema()` is given) intentionally stops the stream, updates `_schemas` at `schemaLocation`, and succeeds on restart. `none` is the default when an explicit `.schema()` *is* supplied. `addNewColumnsWithTypeWidening` (**DBR 16.4+**) requires **`'delta.enableTypeWidening' = 'true'`** on the target Delta table (otherwise writes fail!), widens safe types (`int` → `long`, `float` → `double`; `date` → `timestampNTZ` is **Parquet only**), and rescues incompatible changes (`int` → `string`). |
| **Rescued Data** | Missing `_rescued_data` with explicit schema, or uppercase/lowercase fields being rescued | `.schema(my_schema)`<br>`.option("rescuedDataColumn", "_rescued_data")`<br>`.option("readerCaseSensitive", "false")` | **`[SILENT BUG]`** — `_rescued_data` is added automatically only during schema inference; explicit schemas must declare `rescuedDataColumn`. Stores unknown columns, type mismatches, empty structs, and source `_file_path`. Case mismatches are rescued unless `readerCaseSensitive=false`. |
| **File Discovery** | Choosing between **File Events**, **Classic File Notifications**, and **Directory Listing** | **Default / scale:** `.option("cloudFiles.useManagedFileEvents", "true")` (enable File Events on UC External Location)<br>**Ultra-low latency:** `.option("cloudFiles.useNotifications", "true")` + `.option("cloudFiles.backfillInterval", "1 day")`<br>**Small / backfill / strict IAM:** Directory Listing | **`[SUBOPTIMAL: Cost / Latency]`** — **File Events** uses one managed queue per bucket + cached metadata (recommended for most workloads). **Classic Notifications** reads directly from the cloud queue with no caching hop (lowest latency); add `backfillInterval` as a completeness safety net (never causes duplicates). Incremental listing (`useIncrementalListing`) is deprecated and off by default in newer DBRs. |
| **Rate Limiting** | OOMs on large backfills or wrong option prefix | `.option("cloudFiles.maxFilesPerTrigger", 1000)`<br>`.option("cloudFiles.maxBytesPerTrigger", "10g")`<br>`.writeStream.trigger(availableNow=True)` | **`[SILENT BUG]` / `[SUBOPTIMAL: OOM]`** — Must use the `cloudFiles.` prefix. Default `maxFilesPerTrigger` is **`1000`** (hard limit); `maxBytesPerTrigger` is a **soft limit** (finishes the file that crosses the cap). When both are set, Auto Loader stops at whichever limit is reached first. |
| **SQL & Lakeflow Pipelines** | `read_files()` defaults differ from PySpark `cloudFiles` | `CREATE OR REFRESH STREAMING TABLE bronze_orders AS SELECT *, _metadata.file_path FROM STREAM read_files('/Volumes/cat/sch/vol/raw', format => 'json', schemaHints => 'zip STRING');` | **`[SILENT BUG]`** — `STREAM read_files(...)` runs Auto Loader under the hood and manages `schemaLocation` & checkpoints automatically. **Exam trap:** `read_files` flips two PySpark defaults — `inferColumnTypes` defaults to **`true`** and `useStrictGlobber` defaults to **`true`**. |
| **Auto Loader vs `COPY INTO`** | Choosing ingestion tool for cloud object storage | Use **Auto Loader** (`cloudFiles` / `STREAM read_files`) as the default for cloud files. | **`[SUBOPTIMAL: Scale]`** — Auto Loader scales to millions/billions of files via RocksDB checkpoint state, handles schema inference/evolution, and supports `_rescued_data`. Legacy `COPY INTO` is SQL-only for small file counts and does **not** support `_rescued_data`. |
| **Checkpoints & Schema Location** | Corrupt state or accidental full re-ingestion | Store `checkpointLocation` and `cloudFiles.schemaLocation` in a Unity Catalog Volume **without** a cloud object lifecycle / TTL policy. | **`[ERROR]` / Data Loss** — Auto Loader tracks processed files in RocksDB inside `checkpointLocation`. Lifecycle rules deleting checkpoint files corrupt stream state. Switching to a new `checkpointLocation` abandons history and starts a fresh stream. |

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Initial Load** | Changing `includeExistingFiles` on an already-started stream | `.option("cloudFiles.includeExistingFiles", "false")` *(set before first run only)* | **`[SILENT BUG]`** — Defaults to `true` and is evaluated **only on the first start** — changing it after checkpoint creation has no effect. |
| **File Mutability** | Upstream overwrites existing files in place | Prefer immutable files (`allowOverwrites=false` default); enable `.option("cloudFiles.allowOverwrites", "true")` only if intentional. | **`[SILENT BUG]`** — Defaults to `false` (ignores modified files). Enabling `allowOverwrites=true` reprocesses modified files and can ingest the same file twice in file notification mode. |
| **Path & File Filtering** | Putting suffix globs in `.load()` or mismatched Spark globbing | `.option("pathGlobFilter", "*.json")`<br>`.option("cloudFiles.useStrictGlobber", "true")`<br>`.option("modifiedAfter", "2026-12-01T00:00:00.000+00:00").load(base_path)` | **`[SILENT BUG]`** — `.load(path)` acts as a prefix filter; use `pathGlobFilter` for suffix patterns. Auto Loader's default globber differs from standard Spark unless `useStrictGlobber=true`. Use `modifiedAfter` / `modifiedBefore` to bound partial backfills. |
| **Source Metadata** | Capturing filename/path in UC & Serverless (`input_file_name()` issues) | `df.select("*", F.col("_metadata.file_path"), F.col("_metadata.file_modification_time"))` | **`[SUBOPTIMAL]` / `[SILENT BUG]`** — `_metadata` is a hidden struct (`file_path`, `file_name`, `file_size`, `file_modification_time`) omitted from `SELECT *` — select its fields explicitly. Preferred over legacy `input_file_name()`. |
| **Partition Columns** | Unexpected Hive partition columns or partition drift | `.option("cloudFiles.schemaLocation", s_loc)`<br>`.option("cloudFiles.partitionColumns", "year,month")` *(or `""` to disable)* | **`[SILENT BUG]` / `[SUBOPTIMAL]`** — Auto Loader infers Hive-style directories (`/event=click/date=2026-01-01/`) as columns and **never** evolves partition columns. Set `schemaLocation` even for Parquet/Avro to avoid re-inferring partitions on every restart. |
| **Source Archival / Deletion** | Source directory grows unboundedly, or `cleanSource` fails / deletes skipped files | `.option("cloudFiles.cleanSource", "MOVE")`<br>`.option("cloudFiles.cleanSource.moveDestination", "/Volumes/cat/sch/vol/archive/")` *(or `"DELETE"` with bucket versioning)* | **`[ERROR]` / `[SILENT BUG]`** — For `MOVE`, source and destination **must be in the same external location or volume** (cross-bucket moves fail, and sibling managed storage dirs block permissions). **Huge `foreachBatch` trap:** files become move/delete candidates as soon as `foreachBatch` returns, even if your code skipped a subset of files. |
| **Auditing State** | Need to verify which files Auto Loader discovered/ingested | `SELECT * FROM cloud_files_state('/Volumes/cat/sch/ops/chk/orders');` | Queries Auto Loader's checkpoint metadata directly in SQL without touching internal RocksDB files. |

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **File Events Cadence** | File Events stream falls back to expensive full directory listing | Run File Events streams at least once every **7 days**. | Auto Loader runs a full directory listing on first start, migration, or whenever a File Events stream hasn't run for **more than 7 days** (cache read position expires). |
> | **File Events Errors** | `CF_MANAGED_FILE_EVENTS_RATE_LIMIT_EXCEEDED` or `BACKFILL_IN_PROGRESS` | Reduce concurrent streams on the same external location (or map separate UC Volumes per subdirectory); retry after initial backfill completes. | Too many concurrent streams on one external location hit File Events rate limits; starting with `includeExistingFiles=false` during initial discovery throws `CF_MANAGED_FILE_EVENTS_BACKFILL_IN_PROGRESS`. |
> | **Migration & S3 Prefix Conflicts** | Switching Directory Listing ↔ File Events ↔ Classic Notifications | Directory Listing ↔ File Events: toggle `cloudFiles.useManagedFileEvents` and **keep the same `checkpointLocation`**.<br>S3 File Events ↔ Classic: stop stream, turn off File Events / tear down old queues first. | First run after toggling File Events runs one directory listing to sync the cache. AWS S3 forbids overlapping event notification prefixes on a bucket — stale queues cause setup failures. |
> | **Format Quirks** | Pretty-printed JSON, headerless CSV, or schema evolution on binary/text | JSON arrays/multi-line: `.option("multiLine", "true")`<br>Headerless CSV: `.option("header", "false")` | `multiLine=true` parses multi-line JSON objects (non-splittable, higher memory). `text` and `binaryFile` formats do **not** support schema evolution. |
> | **Selective Re-Ingestion** | Need to reprocess a few corrupted/fixed historical files | Run a one-off batch append, or run a temporary stream with a **fresh `checkpointLocation`** + `modifiedAfter` / `pathGlobFilter`. | Never hand-edit checkpoint files; `allowOverwrites` only works if the file's modification timestamp changes. |

---

> [!example]- Production PySpark Auto Loader (File Events, Hints, Rescue, Rate Limits, `availableNow`)
> ```python
> from pyspark.sql import functions as F
>
> raw_df = (
>     spark.readStream
>     .format("cloudFiles")
>     .option("cloudFiles.format", "json")
>     .option("cloudFiles.useManagedFileEvents", "true")       # Recommended discovery mode (UC External Location)
>     .option("cloudFiles.schemaLocation", "/Volumes/prod/ops/schemas/orders")
>     .option("cloudFiles.inferColumnTypes", "true")           # PySpark default is false (all STRING)
>     .option("cloudFiles.schemaHints", "zip STRING, amount DECIMAL(10,2)")
>     .option("cloudFiles.schemaEvolutionMode", "rescue")      # default: "addNewColumns" (or "none" w/ explicit schema); options: addNewColumns|rescue|failOnNewColumns|none|addNewColumnsWithTypeWidening
>     .option("cloudFiles.useStrictGlobber", "true")           # default PySpark: false; SQL read_files(): true
>     .option("pathGlobFilter", "*.json")                      # Suffix filter (load() only filters prefixes)
>     .option("cloudFiles.maxFilesPerTrigger", 1000)           # default: 1000 (hard limit; cloudFiles.* prefix required!)
>     .option("cloudFiles.maxBytesPerTrigger", "10g")          # Soft limit; stops at whichever hits first
>     .load("/Volumes/prod/raw/landing/orders/")
>     .select(
>         "*",
>         F.col("_metadata.file_path").alias("source_file"),   # Preferred over input_file_name() in UC/Serverless
>         F.col("_metadata.file_modification_time").alias("file_mtime"),
>     )
> )
>
> query = (
>     raw_df.writeStream
>     .format("delta")
>     .outputMode("append")
>     .option("mergeSchema", "true")                           # default: "false"; needed if schemaEvolutionMode="addNewColumns"
>     .option("checkpointLocation", "/Volumes/prod/ops/chk/bronze_orders")
>     .trigger(availableNow=True)                              # Bounded micro-batches (never deprecated once=True)
>     .toTable("prod.bronze.orders")
> )
> query.awaitTermination()                                     # Required in .py
> ```

> [!example]- Lakeflow Declarative Pipelines: SQL `STREAM read_files` & Auto Loader State Audit
> ```sql
> -- read_files flips two PySpark defaults: inferColumnTypes=true and useStrictGlobber=true
> CREATE OR REFRESH STREAMING TABLE prod.bronze.orders
> AS SELECT
>   *,
>   _metadata.file_path AS source_file
> FROM STREAM read_files(
>   '/Volumes/prod/raw/landing/orders',
>   format => 'json',                                  -- options: json | csv | parquet | avro | orc | xml | text | binaryFile
>   schemaHints => 'zip STRING, amount DECIMAL(10,2)',
>   schemaEvolutionMode => 'rescue'                    -- options: addNewColumns | rescue | failOnNewColumns | none | addNewColumnsWithTypeWidening
> );
>
> -- Inspect discovered/ingested files directly from Auto Loader's RocksDB checkpoint
> SELECT * FROM cloud_files_state('/Volumes/prod/ops/chk/bronze_orders');
> ```

> [!question]- Spot the Bug / Quick Self-Check
> 1. `spark.readStream.format("cloudFiles").option("maxFilesPerTrigger", 50)` — why doesn't this rate-limit Auto Loader?
> 2. A running Auto Loader stream was started with `includeExistingFiles=true`. The engineer changes it to `"false"` and restarts with the same `checkpointLocation`. What happens?
> 3. In SQL `STREAM read_files(..., format => 'json')`, an engineer expects all columns to arrive as `STRING` (just like PySpark `cloudFiles`). What actually happens?
> 4. An engineer passes `.schema(explicit_schema)` to Auto Loader and expects `_rescued_data` to catch unexpected columns automatically. Why is `_rescued_data` missing?
> 5. A `foreachBatch` Auto Loader stream sets `cleanSource="MOVE"` with a destination in a different S3 bucket and skips rows failing validation inside `foreachBatch`. List both traps.
>
> > [!success]- Reveal Fixes
> > 1. **`[SILENT BUG]`** — Missing the `cloudFiles.` prefix — must be `.option("cloudFiles.maxFilesPerTrigger", 50)`.
> > 2. **`[SILENT BUG]`** — Nothing changes — `cloudFiles.includeExistingFiles` is evaluated **only on the first start** before checkpoint creation.
> > 3. **`[SILENT BUG]`** — `read_files()` flips two PySpark defaults: `inferColumnTypes` defaults to **`true`** and `useStrictGlobber` defaults to **`true`** (columns will be type-inferred unless explicitly hinted).
> > 4. **`[SILENT BUG]`** — `_rescued_data` is added automatically only during schema inference. With an explicit `.schema(...)`, you must also pass `.option("rescuedDataColumn", "_rescued_data")`.
> > 5. **`[ERROR]` / `[SILENT BUG]`** — For `MOVE`, source and destination **must be in the same external location or volume** (cross-bucket moves fail). Also, files become move/delete candidates as soon as `foreachBatch` returns — even if your code skipped a subset of records.

## Sources

1. [What is Auto Loader? | Databricks](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/)
2. [Auto Loader options reference](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/options)
3. [Configure schema inference and evolution in Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema)
