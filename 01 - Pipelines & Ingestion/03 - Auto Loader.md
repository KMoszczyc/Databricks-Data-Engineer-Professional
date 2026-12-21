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
| **Schema Inference** | JSON/CSV columns all arrive as `STRING`, headerless CSV eats row 1, explicit `.schema()` keeps header row, or bad types | `.option("cloudFiles.inferColumnTypes", "true")`<br>`.option("cloudFiles.schemaLocation", s_loc)`<br>`.option("cloudFiles.schemaHints", "zip STRING, amt DECIMAL(10,2)")` | **`[SILENT BUG]`** *(wrong types / header row trap)* — In PySpark `cloudFiles`, JSON/CSV infer as `STRING` by default (`inferColumnTypes="false"`) after sampling the first **50 GB or 1,000 files** (whichever hits first). CSV assumes **`header="true"` ONLY during schema inference** (headerless CSVs consume row 1 unless `header="false"`); with an **explicit `.schema(...)`**, it falls back to Spark CSV's default **`header="false"`** (ingesting header line as data/rescued unless `header="true"` is set!). `schemaHints` instructs the reader rather than `CAST`-truncating — type mismatches and malformed lines go to `_rescued_data` under default `mode="PERMISSIVE"` (**`[ERROR]`** only if `mode="FAILFAST"`). |
| **Schema Evolution** | Stream fails with `UnknownFieldException` on new columns or silently drops them | **Auto-evolve:** `cloudFiles.schemaEvolutionMode="addNewColumns"` + Job retries + `.option("mergeSchema", "true")` on Delta sink<br>**No failures:** `schemaEvolutionMode="rescue"`<br>**Strict:** `schemaEvolutionMode="failOnNewColumns"`<br>**Widen types:** `schemaEvolutionMode="addNewColumnsWithTypeWidening"` + `'delta.enableTypeWidening' = 'true'` | **`[ERROR]`** *(controlled restart / write fail)* — `addNewColumns` (default when **no** `.schema()` is passed) stops the stream with `UnknownFieldException`, writes `_schemas`, and succeeds on retry (Delta sink throws `[ERROR]` without `mergeSchema="true"`). `failOnNewColumns` halts **without** updating `_schemas`. `addNewColumnsWithTypeWidening` (**DBR 16.4+**) requires **`'delta.enableTypeWidening' = 'true'`** on target (`[ERROR]` otherwise), widens `byte→short→int→long→decimal/double`, `float→double`, wider `decimal`, and `date→timestampNTZ` *(Parquet only)*, and rescues incompatible changes (`int→string`). **`[SILENT BUG]`** — `none` (default **with** explicit `.schema()`) drops new columns silently unless `rescuedDataColumn` is also set. |
| **Rescued Data** | Missing `_rescued_data` with explicit schema, or uppercase/lowercase fields being rescued | `.schema(my_schema)`<br>`.option("rescuedDataColumn", "_rescued_data")`<br>`.option("readerCaseSensitive", "false")` | **`[SILENT BUG]`** *(silent data loss / misplaced cols)* — `_rescued_data` is added automatically only during schema inference; explicit schemas must declare `rescuedDataColumn`. Stores unknown columns, type mismatches, empty structs, and source `_file_path`. Case mismatches are rescued under default `readerCaseSensitive="true"` unless set to `"false"`. |
| **File Discovery** | Choosing between **File Events**, **Classic File Notifications**, and **Directory Listing** | **Default / scale:** `.option("cloudFiles.useManagedFileEvents", "true")` (enable File Events on UC External Location)<br>**Ultra-low latency:** `.option("cloudFiles.useNotifications", "true")` + `.option("cloudFiles.backfillInterval", "1 day")`<br>**Small / backfill / strict IAM:** Directory Listing | **`[SUBOPTIMAL: Cost / Latency]`** — **Directory Listing** hits a production wall on 10M+ file buckets (expensive sequential cloud `LIST` API calls + `503 SlowDown` throttling before reading data). **File Events** uses one managed queue per bucket + cached metadata. **Classic Notifications** reads directly from the cloud queue with no caching hop (lowest latency); add `backfillInterval` as a completeness net (never causes duplicates). Incremental listing (`useIncrementalListing`) is deprecated and off by default. |
| **Rate Limiting** | OOMs on large backfills or wrong option prefix | `.option("cloudFiles.maxFilesPerTrigger", 1000)`<br>`.option("cloudFiles.maxBytesPerTrigger", "10g")`<br>`.writeStream.trigger(availableNow=True)` | **`[SILENT BUG]`** *(ignored option)* — Omitting the `cloudFiles.` prefix causes Spark to ignore the key and fall back to default **`1000`** files/trigger (hard limit). **`[SUBOPTIMAL: OOM]`** — `maxBytesPerTrigger` is a **soft limit** (finishes the file that crosses the cap; a single 25 GB multi-line JSON can OOM executors). Stops at whichever limit hits first. |
| **SQL & Lakeflow Pipelines** | `read_files()` defaults differ from PySpark `cloudFiles` | `CREATE OR REFRESH STREAMING TABLE bronze_orders AS SELECT *, _metadata.file_path FROM STREAM read_files('/Volumes/cat/sch/vol/raw', format => 'json', schemaHints => 'zip STRING');` | **`[SILENT BUG]`** *(unexpected types/globs)* — `STREAM read_files(...)` runs Auto Loader under the hood and manages `schemaLocation` & checkpoints automatically. **Exam trap:** `read_files` flips two PySpark defaults — `inferColumnTypes` defaults to **`true`** and `useStrictGlobber` defaults to **`true`**. |
| **Auto Loader vs `COPY INTO`** | Choosing ingestion tool for cloud object storage | Use **Auto Loader** (`cloudFiles` / `STREAM read_files`) as the default for cloud files. | **`[SUBOPTIMAL: Scale]`** — Auto Loader scales to millions/billions of files via RocksDB checkpoint state, handles schema inference/evolution, and supports `_rescued_data`. Legacy `COPY INTO` is SQL-only for small file counts and does **not** support `_rescued_data`. |
| **Checkpoints & Schema Location** | Corrupt state or accidental full re-ingestion | Store `checkpointLocation` and `cloudFiles.schemaLocation` in a Unity Catalog Volume **without** a cloud object lifecycle / TTL policy. | **`[ERROR]`** *(state corruption)* / **`[SILENT BUG]`** *(duplicate re-ingestion)* — Lifecycle rules deleting checkpoint files corrupt RocksDB state. Switching to a new `checkpointLocation` abandons history and silently re-ingests all existing files. |

> [!info]- Deep Dive: Lifecycle of an Auto Loader Schema Evolution Restart (`_schemas`, Explicit `.schema()` Trap & Type Widening)
> - **Step-by-Step Restart Sequence (`addNewColumns`):** **(1)** Micro-batch encounters a new column `loyalty_tier`. **(2)** Auto Loader immediately writes the evolved schema into `<schemaLocation>/_schemas/` and **intentionally fails** the batch with `UnknownFieldException` (so the running Spark task plan doesn't mismatch mid-batch). **(3)** On the next Lakeflow Job retry, Auto Loader reads the updated `_schemas` file and resumes from the exact uncommitted checkpoint offset — **zero lost or duplicated files**. **(4)** The Delta sink must set `.option("mergeSchema", "true")` (default `"false"`), otherwise the retry fails on write.
> - **Why Explicit `.schema()` Flips Three Defaults at Once:** Passing `.schema(my_schema)` disables schema inference, which silently changes `cloudFiles.schemaEvolutionMode` from `"addNewColumns"` to **`"none"`**, stops adding **`_rescued_data`** automatically, AND flips CSV **`header`** back to Spark's default **`"false"`** (unlike inference mode, which assumes `"true"`). Without explicitly adding `.option("rescuedDataColumn", "_rescued_data")` and `.option("header", "true")` (for headered CSVs), unexpected columns are silently dropped and row 1 is parsed as data!
> - **Why `addNewColumnsWithTypeWidening` Needs Target Opt-In:** Updating `_schemas` widens the reader type without rewriting historical files, which fails on write unless the target Delta table has `'delta.enableTypeWidening' = 'true'`. Incompatible changes (e.g., `int → string`) are never auto-widened — they route to `_rescued_data`.

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Initial Load** | Changing `includeExistingFiles` on an already-started stream | `.option("cloudFiles.includeExistingFiles", "false")` *(set before first run only)* | **`[SILENT BUG]`** — Defaults to `true` and is evaluated **only on the first start** — changing it after checkpoint creation has no effect. |
| **File Mutability** | Upstream overwrites existing files in place | Prefer immutable files (`allowOverwrites=false` default); enable `.option("cloudFiles.allowOverwrites", "true")` only if intentional. | **`[SILENT BUG]`** — Defaults to `false` (ignores modified files). Enabling `allowOverwrites=true` reprocesses modified files and can ingest the same file twice in file notification mode. |
| **Path & File Filtering** | Putting suffix globs in `.load()` or mismatched Spark globbing | `.option("pathGlobFilter", "*.json")`<br>`.option("cloudFiles.useStrictGlobber", "true")`<br>`.option("modifiedAfter", "2026-12-01T00:00:00.000+00:00").load(base_path)` | **`[SILENT BUG]`** — `.load(path)` acts as a prefix filter; use `pathGlobFilter` for suffix patterns. Auto Loader's default globber differs from standard Spark unless `useStrictGlobber=true`. Use `modifiedAfter` / `modifiedBefore` to bound partial backfills. |
| **Source Metadata** | Capturing filename/path in UC & Serverless (`input_file_name()` issues) | `df.select("*", F.col("_metadata.file_path"), F.col("_metadata.file_modification_time"))` | **`[ERROR]`** *(unsupported API)* — Legacy `input_file_name()` is unsupported in UC Standard / Serverless / Spark Connect. **`[SILENT BUG]`** — `_metadata` is a hidden struct (`file_path`, `file_name`, `file_size`, `file_modification_time`) omitted from `SELECT *` unless explicitly selected. |
| **Partition Columns** | Unexpected Hive partition columns or partition drift | `.option("cloudFiles.schemaLocation", s_loc)`<br>`.option("cloudFiles.partitionColumns", "year,month")` *(or `""` to disable)* | **`[SILENT BUG]`** *(locked keys)* — Auto Loader infers Hive-style directories (`/event=click/date=2026-01-01/`) as columns and **never** evolves partition columns. **`[SUBOPTIMAL: Latency]`** — Omitting `schemaLocation` on Parquet/Avro re-infers partitions on every restart. |
| **Source Archival / Deletion** | Source directory grows unboundedly, `cleanSource` fails, or partial uploads / skipped rows are lost | `.option("cloudFiles.cleanSource", "MOVE")`<br>`.option("cloudFiles.cleanSource.moveDestination", "/Volumes/cat/sch/vol/archive/")` *(or `"DELETE"` with bucket versioning)* | **`[ERROR]`** *(cross-location fail)* — For `MOVE`, source and destination **must be in the same external location or volume** (cross-bucket moves fail, and sibling managed storage dirs block permissions). **`[SILENT BUG]`** *(data loss)* — In `foreachBatch`, files become move/delete candidates as soon as `foreachBatch` returns without throwing, **even if your code skipped a subset of rows**; exclude in-flight `.tmp`/`_COPYING_` files via `pathGlobFilter`. |
| **Auditing State** | Need to verify which files Auto Loader discovered/ingested | `SELECT * FROM cloud_files_state('/Volumes/cat/sch/ops/chk/orders');` | Queries Auto Loader's checkpoint metadata directly in SQL without touching internal RocksDB files. |

> [!info]- Deep Dive: Managed File Events vs. Classic Notifications vs. Directory Listing (Architecture, 7-Day Cache & S3 Prefix Rules)
> - **Managed File Events (Recommended Default):** Unity Catalog creates **one** shared cloud notification queue per External Location (S3/ADLS/GCS) and caches file metadata inside Databricks. Multiple streams reading different subdirectories subscribe to that cached event feed with zero per-stream IAM/SQS setup. **7-day cache rule:** If a stream does not run for **>7 days**, its cache cursor expires and Auto Loader runs a one-time full directory listing to resync.
> - **Classic File Notifications:** Each stream maintains its own cloud queue (e.g., AWS SQS / Azure Event Grid) reading directly from storage events with no Databricks caching hop — yielding slightly lower tail latency. Always pair with `cloudFiles.backfillInterval` (e.g., `"1 day"`) to catch dropped cloud events without duplicates.
> - **Directory Listing:** Simple for small folders or strict IAM policies, but cloud `LIST` APIs return only ~1,000 keys per request — causing steep API costs and `503 SlowDown` throttling on 10M+ file buckets.

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **File Events Cadence** | File Events stream falls back to expensive full directory listing | Run File Events streams at least once every **7 days**. | **`[SUBOPTIMAL: Cost / Latency]`** — Auto Loader runs a full directory listing on first start, migration, or whenever a File Events stream hasn't run for **more than 7 days** (cache read position expires). |
> | **File Events Errors** | `CF_MANAGED_FILE_EVENTS_RATE_LIMIT_EXCEEDED` or `BACKFILL_IN_PROGRESS` | Reduce concurrent streams on the same external location (or map separate UC Volumes per subdirectory); retry after initial backfill completes. | **`[ERROR]`** — Too many concurrent streams on one external location hit File Events rate limits; starting with `includeExistingFiles=false` during initial discovery throws `CF_MANAGED_FILE_EVENTS_BACKFILL_IN_PROGRESS`. |
> | **Migration & S3 Prefix Conflicts** | Switching Directory Listing ↔ File Events ↔ Classic Notifications | Directory Listing ↔ File Events: toggle `cloudFiles.useManagedFileEvents` and **keep the same `checkpointLocation`**.<br>S3 File Events ↔ Classic: stop stream, turn off File Events / tear down old queues first. | **`[ERROR]`** (S3 forbids overlapping event notification prefixes on a bucket — stale queues fail setup). **`[SUBOPTIMAL: Latency]`** (first run after toggling File Events runs one directory listing to sync cache). |
> | **Format Quirks** | Pretty-printed JSON, headerless/explicit-schema CSV, or schema evolution on binary/text | JSON arrays/multi-line: `.option("multiLine", "true")`<br>CSV: set `.option("header", "false")` if headerless during inference, or `"true"` if headered with explicit `.schema()` | **`[SUBOPTIMAL: OOM]`** (`multiLine=true` is non-splittable). **`[SILENT BUG]`** (CSV assumes `header="true"` during inference only; explicit `.schema()` reverts to `"false"`!). **`[ERROR]`** (`text` and `binaryFile` formats do **not** support schema evolution). |
> | **Selective Re-Ingestion** | Need to reprocess a few corrupted/fixed historical files | Run a one-off batch append, or run a temporary stream with a **fresh `checkpointLocation`** + `modifiedAfter` / `pathGlobFilter`. | **`[ERROR]` / `[SILENT BUG]`** — Never hand-edit checkpoint files; `allowOverwrites` only re-ingests if the file's modification timestamp changes. |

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
>     .option("cloudFiles.maxBytesPerTrigger", "10g")          # default: None (soft limit; finishes file crossing cap)
>     # .option("cloudFiles.includeExistingFiles", "true")     # default: "true" (read ONLY on first start before checkpoint!)
>     # .option("cloudFiles.allowOverwrites", "false")         # default: "false" (ignores modified files)
>     # .option("readerCaseSensitive", "true")                 # default: "true" (case mismatches go to _rescued_data)
>     # .option("mode", "PERMISSIVE")                          # default: "PERMISSIVE" (routes corrupt rows to _rescued_data; FAILFAST throws [ERROR])
>     # .option("cloudFiles.cleanSource", "OFF")               # default: "OFF"; options: OFF | MOVE | DELETE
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
