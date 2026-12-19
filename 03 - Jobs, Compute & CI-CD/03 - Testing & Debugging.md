---
exam_sections: [1, 8]
priority: 2
status: complete
tags: [databricks, de-pro, pytest, testing, debugging, spark-ui, databricks-connect]
---

# Testing & Debugging

## Universal Rules (Memorize First)

1. **Decouple Transforms for Fast Unit Tests:** Write PySpark business logic as pure `DataFrame -> DataFrame` functions chained with `df.transform(fn)` so `pytest` tests them independently without touching production tables or notebooks.
2. **BOTH `assertDataFrameEqual` AND `assertSchemaEqual` Default to `ignoreNullable=True`:** `assertDataFrameEqual` defaults to `checkRowOrder=False, ignoreNullable=True`; **`assertSchemaEqual` ALSO defaults to `ignoreNullable=True`!** Calling either without `ignoreNullable=False` silently passes nullability regressions (`[SILENT BUG]`).
3. **Databricks Connect v2 = Spark Connect (gRPC):** `databricks-connect` and `pyspark` are **mutually exclusive** in the same Python virtualenv (`[ERROR]`). `spark.sparkContext`, `.rdd`, `df._jdf`, and `df.display()` are **unsupported** over Spark Connect (`[ERROR]`).
4. **Zero-Copy CI Integration Fixtures:** Use **`SHALLOW CLONE`** into an ephemeral dev/CI schema for integration tests (fast, zero data duplication, independent ACLs) — never mutate prod, and beware source `VACUUM` purging files referenced by clones.
5. **Match the Diagnostic Tool to the Symptom:** **Query Profile** (SQL pruning, join strategy, spill, Photon fallback) · **Spark UI** (task skew Median-vs-Max, GC time, streaming tab) · **Driver Logs** (Python tracebacks, `.collect()` / `VACUUM` listing OOM, `ENVIRONMENT_SETUP_ERROR`) · **Executor Logs** (worker container OOM / native segfaults) · **System Tables** (historical spend/audit/network egress).

---

## Tier 1: Must Know

### Decision Matrix A: `pyspark.testing` Assertion Defaults

| Function | `checkRowOrder` | `ignoreNullable` | `ignoreColumnOrder` | Key Optional Params | Top Exam Trap |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`assertDataFrameEqual`** | `False` *(relaxed!)* | `True` *(relaxed!)* | `False` | `ignoreColumnName=False`, `ignoreColumnType=False`, `rtol=1e-5`, `atol=1e-8`, `maxErrors=None`, `showOnlyDiff=False`, `includeDiffRows=False` | **`[SILENT BUG]`** — Passes even if row sort breaks or `nullable=False` flips to `True`! |
| **`assertSchemaEqual`** | N/A | **`True` *(relaxed!)*** | `False` *(Spark 4.0+)* | `ignoreColumnName=False` *(Spark 4.0+)* | **`[SILENT BUG]`** — Plain `assertSchemaEqual(a, b)` **also ignores nullability** unless you pass `ignoreNullable=False`! |

### Decision Matrix B: Diagnostic Tool Triage Matrix

| Observed Symptom | Primary Diagnostic Tool | Exact Metric / Signal | Root Cause & Optimal Fix |
| :--- | :--- | :--- | :--- |
| **Driver OOM** (`java.lang.OutOfMemoryError` on driver) | **Driver Logs** + **Spark UI** | Crash during `.collect()`, `toPandas()`, >8 GB `broadcast()`, or 50M-file `VACUUM`/file listing | **`[SUBOPTIMAL: Cost]`** + **`[ERROR]`** — Scaling worker count won't fix driver OOM! Push logic to executors, enable Serverless **High-memory `32 GB` notebook mode** (default `16 GB` REPL) / resize Classic driver, or switch to Managed File Events / PO |
| **Executor JVM Heap OOM** | **Executor Logs** + **Spark UI** | `java.lang.OutOfMemoryError: Java heap space` + red GC bar (>10% task time) | Skewed shuffle partitions, oversized `BROADCAST` join, or un-evicted JVM state — fix skew/AQE or resize executor heap |
| **Executor Off-Heap Killed (`exit 137`)** | **Executor Logs** + **Cluster Events** | `ExecutorLostFailure (exit code 137)` with **no** `Java heap space` stack trace! | Native off-heap memory exhaustion (Linux OOM-killer): **RocksDB** streaming state leak, oversized **Arrow / Pandas UDF** batch (`maxRecordsPerBatch=10000`), or C-extensions — bound state with watermarks, lower Arrow batch size, or increase executor RAM/overhead |
| **199 tasks finish in 2s, 1 task takes 45m** | **Spark UI → Stages tab** | Huge **Median vs. Max** gap in task duration & Shuffle Read Bytes | **Data skew** (often `NULL` or dummy keys) — isolate `NULL`s, leave AQE `skewJoin` enabled, or salt hot join key |
| **Slow SQL query / full table read** | **Query Profile** | Low % **files/bytes pruned**, `SortMergeJoin` on small dim, or `Spill (Disk)` | Fix sargable filter / Liquid Clustering, add `BROADCAST` hint, tune AQE (see [[01 - Delta Optimization, Caching & Query Profile]]) |
| **High Photon DBU bill, slow runtime** | **Query Profile** | Low **Task time in Photon %** (gray JVM fallback nodes) | Python/Scala UDF forcing JVM fallback — rewrite with built-in SQL / UC SQL UDF (see [[03 - UDFs & AI Functions]]) |
| **External API blocked on Serverless** | **System Tables** | `system.access.outbound_network` (`access_type = 'DENY'`) | **Serverless Egress Control** blocking destination (see [[01 - System Tables]]) |
| **Multi-task job traceback** | **Jobs UI / CLI / API** | `jobs get-run-output <task_run_id>` | Must pass child **task** `run_id` (5 MB / 60-day cap; see [[03 - Databricks CLI]]) |

### Core Exam Traps

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **`assertDataFrameEqual` & `assertSchemaEqual` Defaults** | Calling `assertDataFrameEqual(actual, expected)` or `assertSchemaEqual(s1, s2)` without strict flags | Pass **`ignoreNullable=False`** (and `checkRowOrder=True` on `assertDataFrameEqual`, plus `rtol`/`atol` for floats) | **`[SILENT BUG]`** — **Both** functions default to **`ignoreNullable=True`** (and `assertDataFrameEqual` defaults to `checkRowOrder=False`), silently passing broken nullability and sorting! |
| **`databricks-connect` vs. `pyspark` Conflict** | Having both packages installed in the same local/CI virtualenv | Uninstall `pyspark`; install **`databricks-connect`** only and use `DatabricksSession.builder.getOrCreate()` | **`[ERROR]`** *(import/init failure)* — Mutually exclusive packages; installing both causes initialization failures. |
| **Spark Connect API Limitations** | Calling `spark.sparkContext`, `.rdd`, `df._jdf`, or `df.display()` in Databricks Connect / Serverless | Rewrite using DataFrame/SQL APIs (no RDDs, no Py4J `_jdf`, no `sc.setLogLevel`) | **`[ERROR]`** *(unsupported API)* — Spark Connect uses gRPC client-server decoupling; client has no driver JVM access (breaks RDD-based libs like GraphFrames). |
| **Driver vs. Executor Heap vs. `exit 137` OOM** | Adding more worker nodes when the **driver** crashes on `.collect()` / `VACUUM`, or chasing Java GC logs on native `exit 137` | Check Driver vs. Executor logs first; fix `.collect()` / list overhead or enable `32 GB` High-memory notebook mode; bound RocksDB/Arrow memory for `exit 137` | **`[SUBOPTIMAL: Cost]`** + **`[ERROR]`** — Scaling workers does nothing for driver memory exhaustion, and JVM heap tuning won't catch off-heap RocksDB/Arrow kills. |
| **Integration Test Table Copying** | Using `DEEP CLONE` (slow/costly) or testing directly on prod tables | `CREATE TABLE ci_ephemeral.orders SHALLOW CLONE prod.silver.orders;` + drop schema on teardown | **`[SUBOPTIMAL: Cost + Latency]`** (`DEEP CLONE` duplicates TB of files). **`[ERROR]`** *(missing file failure)* if source runs `VACUUM` purging files referenced by a long-lived `SHALLOW CLONE`. |

> [!info]- Deep Dive: Spark Connect gRPC Architecture & Why Driver OOM, JVM Heap OOM, and `exit 137` Look Completely Different
> - **Spark Connect Decoupling:** Databricks Connect v2 and Serverless run your Python code as a thin **gRPC client** shipping unresolved logical plans to a remote Spark driver. There is no local JVM or Py4J bridge — which is why anything reaching into the JVM (`spark.sparkContext`, `.rdd`, `df._jdf`, `sc.setLogLevel`) fails immediately with **`[ERROR]`**.
> - **30-Second OOM Triage:** **(1) Driver OOM** = crash in driver logs during `.collect()`, `toPandas()`, `broadcast()`, or `VACUUM` file listing (adding workers never helps!). **(2) Executor JVM Heap OOM** = `Java heap space` + high Spark UI GC time (>10%). **(3) Executor `exit 137`** = Linux kernel killed the container for **native off-heap** RAM exhaustion (RocksDB state store, Arrow/Pandas UDF batches) with **no** Java stack trace.

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Spark UI Skew & GC Reading** | Looking only at *average* task duration while a stage stalls | Compare **Median vs. Max** task duration/bytes in Stages tab; check **GC Time** (>10% = heap pressure) | **`[SUBOPTIMAL: Latency]`** — One skewed partition hides behind a healthy median/average metric. |
| **Interactive vs. IDE Debugging** | Print-debugging full job runs instead of stepping through breakpoints | Workspace: **built-in notebook debugger**. Local IDE: `databricks auth login --configure-serverless` + Databricks Connect | **`[SUBOPTIMAL: Debugging Time]`** — Interactive breakpoints speed root-cause iteration on notebooks and modular Python packages. |
| **CI Test Fixture Hygiene** | Creating a new `SparkSession` inside every `pytest` function | Share one `@pytest.fixture(scope="session")` returning `DatabricksSession.builder.serverless(True).getOrCreate()` | **`[SUBOPTIMAL: Latency]`** — Re-establishing sessions per test slows CI runs sharply. |
| **Pipeline DAG Testing** | Running full production refresh just to catch a SQL typo in LDP | Test pure helpers in `utilities/` via `pytest`, then run `databricks bundle run <pipe> --validate-only` | **`[SUBOPTIMAL: Cost / Risk]`** — `--validate-only` checks the full pipeline graph without writing output data. |

> [!info]- Deep Dive: Production PySpark Test Pyramid (`pytest` Parametrize → `SHALLOW CLONE` → `--validate-only`)
> 1. **Unit Tests (Fast, Pure):** Isolate business transforms as `DataFrame -> DataFrame` functions called via `df.transform(fn)` and test null/boundary/negative cases with `@pytest.mark.parametrize` + strict `ignoreNullable=False, checkRowOrder=True`.
> 2. **Integration Tests (Zero-Copy):** Clone prod tables into an ephemeral CI schema via `SHALLOW CLONE` (independent ACLs, zero byte duplication), run end-to-end writes/expectations, and `DROP SCHEMA ... CASCADE` on teardown before prod `VACUUM` expires referenced files.
> 3. **Pipeline Graph Check:** Run `databricks bundle run <pipeline> --validate-only` in CI to catch SQL syntax errors, missing tables, and invalid `AUTO CDC` configs without processing production data.

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **Spark Connect CTAS & `dbutils`** | `CREATE TABLE ... AS SELECT` or credential/workflow `dbutils` calls failing over Databricks Connect | Use `df.write.saveAsTable("cat.sch.tbl")` instead of CTAS; restrict local `dbutils` usage | **`[ERROR]`** *(unsupported API)* — Spark Connect blocks `dbutils` credential, library, and notebook workflow subsets locally. |
> | **Classic Hardware Telemetry** | Checking whether Classic cluster was CPU-bound vs. memory-bound vs. swapping last Tuesday | Query `system.compute.node_timeline` (filter `driver = true` vs. workers; inspect `mem_swap_percent`) | **`[SILENT BUG]`** *(empty result on Serverless)* — See [[01 - System Tables]]; Classic clusters only (Serverless does not log node rows here). |
> | **Log4j Level Changes** | Calling `spark.sparkContext.setLogLevel("DEBUG")` on Serverless / Databricks Connect | Unsupported via `sparkContext` — use Python `logging` module in app code | **`[ERROR]`** *(unsupported API)* — `sparkContext` is blocked in Spark Connect environments. |

---

> [!example]- `pytest` Fixture (`DatabricksSession`), `DataFrame.transform()` & Strict Assertions
> ```python
> # tests/conftest.py — install databricks-connect ONLY (NEVER alongside pyspark!)
> import pytest
> from databricks.connect import DatabricksSession
>
> @pytest.fixture(scope="session")
> def spark():
>     # serverless(True) uses default profile configured via `databricks auth login --configure-serverless`
>     return DatabricksSession.builder.serverless(True).getOrCreate()
>
> @pytest.fixture(scope="module")
> def cloned_orders_table(spark):
>     # Fast zero-copy SHALLOW CLONE for integration tests (independent ACLs; safe unless source VACUUMs old files)
>     spark.sql("CREATE SCHEMA IF NOT EXISTS ci_test_tmp")
>     spark.sql("""
>         CREATE OR REPLACE TABLE ci_test_tmp.orders
>         SHALLOW CLONE prod.silver.orders
>     """)
>     yield "ci_test_tmp.orders"
>     spark.sql("DROP SCHEMA IF EXISTS ci_test_tmp CASCADE")  # teardown keeps CI workspace clean
> ```
>
> ```python
> # tests/test_transforms.py
> import pytest
> from pyspark.sql import functions as F
> from pyspark.testing import assertDataFrameEqual, assertSchemaEqual
>
> def clean_orders(df):
>     # Pure composable transform: decouples business logic from I/O for fast unit testing
>     return df.filter(F.col("amount") > 0).withColumnRenamed("amt", "amount")
>
> @pytest.mark.parametrize(
>     "rows, expected_rows",
>     [
>         ([(1, 10.0), (2, -5.0)], [(1, 10.0)]),
>         ([(3, 0.0), (4, 25.5)], [(4, 25.5)]),
>     ],
> )
> def test_clean_orders(spark, rows, expected_rows):
>     sample = spark.createDataFrame(rows, "order_id INT, amt DOUBLE")
>     expected = spark.createDataFrame(expected_rows, "order_id INT, amount DOUBLE")
>
>     actual = sample.transform(clean_orders)
>     assertSchemaEqual(
>         actual.schema,
>         expected.schema,
>         ignoreNullable=False,                          # default: True (relaxed! MUST pass False to enforce nullability!)
>         ignoreColumnOrder=False,                       # default: False (Spark 4.0+ optional kwarg)
>         # ignoreColumnName=False,                      # default: False (Spark 4.0+ optional kwarg)
>     )
>     assertDataFrameEqual(
>         actual,
>         expected,
>         checkRowOrder=True,                            # default: False (passes silently if sort breaks!)
>         ignoreNullable=False,                          # default: True (passes silently if nullability flips!)
>         ignoreColumnOrder=False,                       # default: False
>         ignoreColumnName=False,                        # default: False
>         ignoreColumnType=False,                        # default: False
>         rtol=1e-5,                                     # default: 1e-5 (relative float tolerance)
>         atol=1e-8,                                     # default: 1e-8 (absolute float tolerance)
>         maxErrors=None,                                # default: None (show all errors)
>         showOnlyDiff=False,                            # default: False
>         includeDiffRows=True,                          # default: False; prints offending rows on failure
>     )
> ```

> [!question]- Spot the Bug / Quick Self-Check (Multi-Topic Scenarios)
> 1. **Silent `pytest` Regression:** After refactoring a transform, a non-nullable column becomes nullable and output sorting breaks — yet `assertDataFrameEqual(actual, expected)` passes in CI. Why?
> 2. **Databricks Connect CI Failure:** A CI script runs `pip install pyspark databricks-connect`, calls `spark.sparkContext.setLogLevel("INFO")`, and runs `df.display()`. List **all three** `[ERROR]` causes.
> 3. **Driver OOM Misdiagnosis:** A nightly Classic job fails with `java.lang.OutOfMemoryError` during `df.toPandas()` followed by a huge `VACUUM` on a 50M-file table. The team doubles worker count from 8 to 16 — and it crashes identically. Why?
> 4. **Spark UI Skew + Executor GC:** In the Spark UI Stages tab, 199 of 200 tasks finish in 3 seconds, 1 task runs for 40 minutes reading 80 GB, and GC time bars exceed 15%. What is the root cause and fix?
> 5. **Integration Test Cost & Fragility:** A team runs `DEEP CLONE` of a 20 TB prod table before every PR test, then switches to `SHALLOW CLONE` kept alive for 30 days while prod runs `VACUUM RETAIN 168 HOURS`. What goes wrong in each?
>
> > [!success]- Reveal Fixes
> > 1. **`[SILENT BUG]`** — **Both** `assertDataFrameEqual` **and** `assertSchemaEqual` default to **`ignoreNullable=True`** (and `assertDataFrameEqual` defaults to **`checkRowOrder=False`**). Explicitly pass `ignoreNullable=False, checkRowOrder=True`!
> > 2. **`[ERROR]` (all three):** (1) `pyspark` and `databricks-connect` are **mutually exclusive** (install `databricks-connect` only). (2) `spark.sparkContext` is **unsupported** over Spark Connect (gRPC). (3) `df.display()` is **unsupported** over Databricks Connect.
> > 3. **`[SUBOPTIMAL: Cost]` + `[ERROR]`** — Both `toPandas()` and giant `VACUUM` file-listing are **driver-intensive**, not worker-intensive! Adding workers never adds driver RAM. Fix: avoid pulling large frames to the driver, resize the driver (or Serverless High-memory mode), and use Predictive Optimization / smaller `VACUUM` cadence.
> > 4. **Data skew + JVM heap pressure:** Massive Median-vs-Max task gap indicates a skewed partition (often `NULL`/hot keys), driving spill & GC pauses (>10%). Fix: isolate `NULL`s/hot keys, ensure AQE `skewJoin` is enabled, or salt the skewed join key (and check executor RAM / Photon).
> > 5. **(1) `[SUBOPTIMAL: Cost + Latency]`** — `DEEP CLONE` duplicates 20 TB on every PR (use ephemeral **`SHALLOW CLONE`** and drop schema after the test). **(2) `[ERROR]`** — Keeping a `SHALLOW CLONE` alive past prod's 7-day `VACUUM` retention breaks reads once prod purges referenced Parquet files!

## Sources

1. [Databricks Connect limitations & Spark Connect](https://docs.databricks.com/aws/en/dev-tools/databricks-connect/limitations)
2. [Unit testing PySpark with `pytest` & `pyspark.testing`](https://docs.databricks.com/aws/en/dev-tools/databricks-connect/testing)
3. [Shallow & deep clones in Delta Lake](https://docs.databricks.com/aws/en/delta/clone)
4. Internal links: [[01 - Delta Optimization, Caching & Query Profile]] · [[01 - System Tables]] · [[03 - Databricks CLI]] · [[04 - Databricks REST API & SDK]]
