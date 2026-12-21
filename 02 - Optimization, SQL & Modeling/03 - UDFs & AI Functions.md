---
exam_sections: [1, 3]
priority: 2
status: complete
tags: [databricks, de-pro, udfs, unity-catalog, ai-functions, ai-query]
---

# UDFs & AI Functions

## Universal Rules (Memorize First)

1. **Execution-Speed Hierarchy:** **Built-in Spark/Photon Functions → UC SQL UDF → Pandas (Vectorized) UDF → Classic Python UDF**. Never default to a row-by-row Python UDF when SQL or built-in expressions work.
2. **Photon Fallback Rule:** Classic Python and Scala UDFs break Photon vectorization and force JVM fallback (`[SUBOPTIMAL: Cost + Latency]`). UC SQL UDFs compile natively into Catalyst/Photon.
3. **UC Python UDF (`environment_version = '6'`):** Required to use the `SECRETS (...)` clause; defaults to **`NOT DETERMINISTIC`** (declare `DETERMINISTIC` explicitly if pure); add **`STRICT ISOLATION`** for `eval`/`exec`, local disk writes, or mutating globals/env vars; callers need `EXECUTE` + `USE CATALOG/SCHEMA` only (**no** `READ VOLUME` for the UDF's wheel).
4. **Persist AI Function Outputs Once:** Evaluating LLMs is expensive and slow — run AI functions **once** per row and materialize into a Delta table (or incremental Streaming Table). Never embed `ai_query()` inside a live BI view (`[SUBOPTIMAL: Cost + Latency]`).
5. **Batch `ai_query()` Resilience:** Always set **`failOnError => false`** (especially with **`responseFormat`** JSON schema) on large batch datasets so isolated malformed outputs return a `STRUCT` with error details instead of aborting a multi-million-row job.

---

## Tier 1: Must Know

### Decision Matrix A: UDF Type Selector

| UDF Type | Engine / Photon | Serialization | Governance | Best Use Case | Top Exam Trap |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Built-in Spark / SQL Functions** | **Native Photon / Catalyst** | None | N/A | Always first choice | Rewriting built-ins as UDFs causes Photon fallback |
| **Unity Catalog SQL UDF** | **Native Photon / Catalyst** | None | UC `EXECUTE` | Reusable scalar math/string rules, ABAC masks/row filters | Fastest UDF option; zero Python overhead |
| **Pandas UDF (`@pandas_udf`) / Iterator** | JVM + Arrow batches (exits Photon) | Vectorized Apache Arrow | Notebook/wheel (or UC Python) | Complex NumPy/SciPy/ML batch scoring | Standard `Series -> Series` reloads heavy models per batch — use `Iterator[pd.Series]` |
| **Classic PySpark Python UDF** | JVM ↔ Python (exits Photon) | **Row-by-row pickle** | Notebook/wheel | Avoid unless no SQL or vectorized option exists | Slowest; black box to Catalyst; crashes on `None` |
| **UC Python UDF (`environment_version = '6'`)** | Sandboxed serverless/isolated Python | Arrow / isolated runtime | UC `EXECUTE` + `SECRETS` | Governed reusable Python needing custom `.whl`, PyPI, or external APIs | Defaults to **`NOT DETERMINISTIC`**; `SECRETS` requires `environment_version >= '6'` |

### Decision Matrix B: Built-in Task AI Functions vs. `ai_query()`

| Option | Endpoint / Setup | Control & Output Format | Best Use Case |
| :--- | :--- | :--- | :--- |
| **Task-Specific Built-ins** (`ai_classify`, `ai_extract`, `ai_summarize`, `ai_mask`, `ai_analyze_sentiment`, `ai_translate`, `ai_parse_document`) | **Zero-config** built-in models (no custom endpoint setup) | Fixed optimized prompts & signatures | Fast classification, entity extraction, PII masking, PDF/invoice parsing (`ai_parse_document`) |
| **`ai_query()`** | Foundation Model APIs (`system.ai`), fine-tuned, or external endpoints | Custom prompts, `modelParameters`, strict **`responseFormat`** JSON schema, **`failOnError => false`** | Structured extraction into typed schemas, custom models, high-throughput batch inference with DLQ error capture |

### Core Exam Traps

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **UC SQL UDF** | Writing simple mapping/masking logic as a Python UDF | `CREATE OR REPLACE FUNCTION cat.sch.fn(...) RETURNS ... RETURN ...` | **`[SUBOPTIMAL: Cost + Latency]`** if done in Python. UC SQL UDFs compile directly into Catalyst/Photon and are ideal for ABAC column masks/row filters. |
| **Pandas vs. Iterator Pandas UDF** | Loading an ML model or large lookup dict inside a plain `Series -> Series` `@pandas_udf` | Use `@pandas_udf("double") def fn(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:` and load state **once before the `for` loop** | **`[SUBOPTIMAL: Memory / Latency]`** — Plain Pandas UDF runs per batch (reloads model repeatedly); Iterator variant initializes once per **partition**. |
| **Classic Python UDF** | Row-by-row serialization, Photon fallback, or unhandled `None` | Replace with built-in SQL / UC SQL UDF / Pandas UDF; guard `if x is None: return None` | **`[SUBOPTIMAL: Execution Time + Cost]`** *(pickle + Photon → JVM fallback)*. **`[ERROR]`** *(runtime Python `TypeError`/`AttributeError` on unexpected `None` values)*. |
| **UC Python UDF `SECRETS` & `environment_version`** | Declaring `SECRETS (...)` with `environment_version = 'None'`, omitting version, missing owner `READ SECRET`, or running on Dedicated access mode | Set **`environment_version = '6'`** inside `ENVIRONMENT (...)`; grant UDF **owner** `READ SECRET` at create time (callers need `EXECUTE` only) | **`[ERROR]`** *(DDL/runtime)* — `SECRETS (...)` requires `environment_version >= '6'` and owner `READ SECRET` on the 3-level UC secret (`catalog.schema.key`). Supported on Serverless & SQL Warehouses (Classic requires **DBR 19+ Standard access mode**; direct invocation is **unsupported on Dedicated access mode**!). **`[SUBOPTIMAL: Security]`** — Never return raw secret values in UDF output. |
| **UC Python UDF Isolation & Permissions** | Writing scratch files / calling `eval()` without `STRICT ISOLATION`, or granting callers `READ VOLUME` on wheel volume | Add `STRICT ISOLATION` when mutating state/files/env; grant callers `USE CATALOG`, `USE SCHEMA`, **`EXECUTE`** only | **`[SILENT BUG]`** *(cross-call state leak)* — Default shared isolation reuses sandboxes across UDFs with the same owner/session (faster & lower memory, but leaks global/filesystem state). Callers do **not** need `READ VOLUME` for the UDF's `.whl`. |
| **`ai_query` Batch Failures** | Running `ai_query` over millions of rows with default `failOnError` or manual Python loops | Submit **one full-table query** with **`failOnError => false`** and **`responseFormat`** (JSON Schema or DDL `STRUCT<...>`); route error rows to DLQ | **`[ERROR]`** *(job abort)* — Default `failOnError => true` aborts the entire job on a single malformed generation or rate limit. **`[SUBOPTIMAL: Latency]`** — Never loop row-by-row; let Spark parallelize natively. |
| **AI Function Cost Trap** | Embedding `ai_query()` / `ai_classify()` inside a standard SQL view queried repeatedly by BI | Materialize once into a Delta table (or incremental Streaming Table for new files/rows) | **`[SUBOPTIMAL: Cost + Latency]`** — A live SQL view re-invokes the LLM on every dashboard refresh. |

> [!info]- Deep Dive: Why UDF Choice Dictates Cost & Speed (Catalyst Inlining vs. Arrow Batches vs. Pickle + Photon Fallback)
> - **UC SQL UDF (Fastest):** Catalyst **inlines** the SQL expression directly into the query plan — preserving predicate pushdown, column pruning, and native C++ **Photon** vectorization with zero serialization overhead.
> - **Classic Python UDF (Slowest):** Acts as an opaque black box to Catalyst (blocks filter pushdown), drops Photon back to the JVM, and serializes rows **one by one via Python `pickle`** over a loopback socket between JVM and Python workers.
> - **Iterator Pandas UDF (Best for ML/SciPy):** Transfers data in columnar **Apache Arrow** batches (`maxRecordsPerBatch` default **`10000`**), eliminating per-row pickling, while letting you load models/dicts **once per partition** before iterating batches.

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **`ai_query` Return Type With `failOnError => false`** | Treating output as plain `STRING`, referencing `.result`, or ignoring `errorMessage` | Access **`res.response`** and **`res.errorMessage`** on the returned **`STRUCT<response, errorMessage>`**; route `errorMessage IS NOT NULL` to a DLQ | **`[ERROR]`** *(plan-time)* — Referencing `.result` or treating `STRUCT` as `STRING` fails (`.result` is a common exam distractor!). **`[SILENT BUG]`** *(silent `NULL`s)* — Reading `res.response` without filtering `res.errorMessage IS NOT NULL` silently writes `NULL`s for rate-limited/malformed rows! Modern built-in endpoints use `system.ai.*` names alongside `databricks-*`. |
| **Unstructured Document Pipeline** | Running `ai_extract` directly on raw PDF binary bytes or passing a string URI to `ai_parse_document` | Chain **`ai_parse_document(content [, options])`** where `content` is `BINARY` bytes (from `READ_FILES(..., format => 'binaryFile')`) or a UC `FILE` reference → downstream `ai_classify()` / `ai_extract()` | **`[ERROR]`** *(type mismatch)* — `ai_parse_document` requires `BINARY` bytes (or a UC `FILE` ref), **not** a string `file_uri`. **`[SUBOPTIMAL: Accuracy / Cost]`** — Sending unparsed raw PDF bytes directly into `ai_extract`/`ai_query`. |
| **Python UDTFs & SQL Table Functions** | Trying to return multiple rows per input row from a scalar UDF | Use `@udtf(returnType=...)` (Python) or `CREATE FUNCTION ... RETURNS TABLE (...)` (SQL) | **`[ERROR]`** — Scalar UDFs must return 1 value per row (1-to-1). Use UDTFs/table functions for 1-to-many expansions. |
| **Streaming AI Enrichment** | Re-scoring historical rows on every batch job run | Pair Auto Loader (`cloudFiles`) on a UC Volume with a **Streaming Table** calling `ai_parse_document`/`ai_query` | **`[SUBOPTIMAL: Cost]`** — Incremental Streaming Tables invoke AI inference **exactly once** per newly arriving record/document. |
| **Multi-Col Iterator UDFs & `mapInPandas`/`applyInPandas`** | Passing two separate `Iterator[pd.Series]` args, decorating `mapInPandas`/`applyInPandas` with `@pandas_udf`, or skewed group OOM | Multi-col Iterator: `Iterator[Tuple[pd.Series, pd.Series]] -> Iterator[pd.Series]`.<br>`mapInPandas`/`applyInPandas`: pass a **plain Python function** (no `@pandas_udf`). | **`[ERROR]`** — Multiple `Iterator` args or `@pandas_udf` on `mapInPandas`/`applyInPandas` fail. **`[SUBOPTIMAL: OOM]`** — `applyInPandas` loads each **entire group** into a single worker's RAM (skew risk). |
| **UC Python UDF Determinism** | Expecting Spark to cache/optimize repeated calls to a pure UC Python UDF | Declare **`DETERMINISTIC`** explicitly when output depends solely on input | **`[SUBOPTIMAL: Latency]`** — UC Python UDFs default to **`NOT DETERMINISTIC`**. |

> [!info]- Deep Dive: UC Python UDF Sandbox Sharing vs. `STRICT ISOLATION` & Production `ai_query` DLQ Pattern
> - **Sandbox Isolation:** Without `STRICT ISOLATION`, UC Python UDFs sharing the same `(owner, session)` reuse a single sandbox process to cut startup latency and RAM. Any write to `/tmp`, mutation of `os.environ`, or cached module global can silently bleed into concurrent calls. Adding **`STRICT ISOLATION`** spawns a clean isolated sandbox per execution context.
> - **Production `ai_query` DLQ Pattern:** Because batch LLM inference encounters intermittent `429` throttling or schema-invalid JSON outputs, never set `failOnError => true` (default) on millions of rows. Instead: **(1)** materialize the raw `STRUCT<response, errorMessage>` once into a staging Delta table with `failOnError => false`; **(2)** promote rows where `errorMessage IS NULL` to Silver; **(3)** route `errorMessage IS NOT NULL` to a dead-letter queue (DLQ) for targeted retry without paying to re-infer the 99% that succeeded.

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **Arrow Batch Memory Tuning** | Pandas UDF worker OOMs on wide columns / large text / embeddings | Lower `spark.sql.execution.arrow.maxRecordsPerBatch` (e.g., `1000` instead of default `10000`) | **`[ERROR]`** *(OOM)* — Large Arrow batches spike Python worker RAM. |
> | **Pandas / Arrow Null Coercion** | Integer column containing `None`/`NaN` inside a Pandas UDF returning `INT`/`LONG` | Fill nulls (`.fillna(...)`) or use Pandas nullable dtypes (`Int64`) matching the declared Spark return schema | **`[ERROR]`** *(Arrow cast failure)* / **`[SILENT BUG]`** — Standard NumPy `int64` cannot hold `NaN`, silently upcasting to `float64` or breaking schema validation. |
> | **`ai_query` in PySpark** | Calling SQL AI functions inside a PySpark pipeline | `df.withColumn("res", F.expr("ai_query('endpoint', text, failOnError => false)"))` | **`[SUBOPTIMAL: Latency]`** if looped in Python instead — `F.expr(...)` reuses Databricks' native batching & retry engine. |
> | **Other Built-in AI Functions** | Niche built-in text helpers | `ai_gen(prompt)`, `ai_fix_grammar(text)`, `ai_similarity(a, b)` | **`[ERROR]`** if unsupported in region / < DBR 15.4 LTS — Zero-config built-ins; verify availability. |
> | **Serverless Egress Blocks** | UC Python UDF calling an external HTTP API fails on Serverless | Check Serverless Egress Control policies and audit `system.access.outbound_network` (`access_type = 'DENY'`) | **`[ERROR]`** *(network blocked)* — See [[01 - System Tables]]; outbound egress is governed separately from UC grants. |

---

> [!example]- UC SQL Scalar UDF & UC Python UDF (`environment_version = '6'`, `SECRETS`, `STRICT ISOLATION`)
> ```sql
> -- 1. UC SQL UDF (fastest option: compiled into Catalyst / Photon, zero Python overhead)
> CREATE OR REPLACE FUNCTION prod.shared.clean_region(raw STRING)
> RETURNS STRING
> DETERMINISTIC                                        -- default for SQL UDFs is inferred; explicit for clarity
> RETURN CASE UPPER(TRIM(raw))
>   WHEN 'US' THEN 'NORTH_AMERICA'
>   WHEN 'CA' THEN 'NORTH_AMERICA'
>   ELSE 'OTHER'
> END;
>
> -- 2. UC Python UDF (governed reusable Python with custom wheel, secrets & strict isolation)
> CREATE OR REPLACE FUNCTION prod.shared.score_external(text_col STRING)
> RETURNS STRING
> LANGUAGE PYTHON
> DETERMINISTIC                                        -- default for UC Python UDF is NOT DETERMINISTIC!
> STRICT ISOLATION                                     -- default: shared sandbox per owner/session; add if using eval()/exec()/local files/env mutation
> ENVIRONMENT (
>   dependencies = '["requests==2.32.3", "/Volumes/prod/ops/wheels/scorer-1.0.0-py3-none-any.whl"]',  -- JSON array: PyPI, UC Volume .whl, or URLs
>   environment_version = '6'                          -- options: 'None' or version string; MUST be >= '6' for SECRETS! Classic requires DBR 19+ Standard access mode
> )
> SECRETS (
>   prod.sec.scoring_api_key                           -- 3-level UC secret (NOT workspace scope:key!); owner needs READ SECRET at CREATE time
> )
> AS $$
> import json
> from databricks.secrets import get
>
> def handler(val):
>     if val is None:
>         return None
>     # Callers only need EXECUTE on the UDF (NO READ SECRET or READ VOLUME required!)
>     _api_key = get(catalog="prod", schema="sec", key="scoring_api_key")
>     return json.dumps({"len": len(val), "has_key": bool(_api_key)})
> return handler(text_col)
> $$;
>
> -- Callers need USE CATALOG + USE SCHEMA + EXECUTE only (NO READ VOLUME required on wheel volume!)
> GRANT EXECUTE ON FUNCTION prod.shared.score_external TO data_engineers;
> ```

> [!example]- PySpark Pandas UDF vs. Iterator Pandas UDF (Partition-Level Init)
> ```python
> from typing import Iterator, Tuple
> import pandas as pd
> from pyspark.sql.functions import pandas_udf
>
> # AVOID loading heavy models inside a plain Series -> Series Pandas UDF (reloads every batch!)
> # BETTER: Iterator[pd.Series] loads the model ONCE per Spark partition
> @pandas_udf("double")                                # vectorized over Apache Arrow (maxRecordsPerBatch default: 10000)
> def score_batch(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
>     multiplier = load_model_once()                   # runs once per partition, NOT once per batch/row
>     for batch in batches:
>         yield batch.fillna(0.0) * multiplier
>
> # Multi-column Iterator Pandas UDF: MUST use ONE Iterator[Tuple[...]] (two separate Iterator args throw [ERROR]!)
> @pandas_udf("double")
> def weighted_score(batches: Iterator[Tuple[pd.Series, pd.Series]]) -> Iterator[pd.Series]:
>     for val, weight in batches:
>         yield val.fillna(0.0) * weight.fillna(1.0)
>
> # mapInPandas / applyInPandas take a PLAIN function (NEVER decorate with @pandas_udf!)
> # Trap: applyInPandas loads each ENTIRE group into one worker's RAM (OOM risk on skewed keys)
> def transform_pdf(batches: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
>     for pdf in batches:
>         yield pdf.assign(score=pdf["val"] * 2)
>
> mapped_df = df.mapInPandas(transform_pdf, schema="id INT, val DOUBLE, score DOUBLE")
> ```

> [!example]- Production Batch `ai_query()` (`responseFormat` + `failOnError => false`) & Built-in Doc Pipeline
> ```sql
> -- 1. Batch inference persisted ONCE into a Delta table (NEVER put in a live BI view!)
> CREATE OR REPLACE TABLE prod.silver.feedback_enriched AS
> SELECT
>   message_id,
>   ai_query(
>     endpoint => 'system.ai.meta-llama-3-3-70b-instruct', -- system.ai.* built-in, fine-tuned, or external endpoint (legacy databricks-* also valid)
>     request  => CONCAT('Classify sentiment of: ', message_body),
>     modelParameters => named_struct('temperature', 0.0, 'max_tokens', 256),  -- optional determinism/length controls
>     responseFormat => 'STRUCT<sentiment:STRING, score:INT>', -- concise DDL STRUCT (alternative: '{"type":"json_schema",...}' or '{"type":"json_object"}')
>     failOnError => false                             -- default: true (aborts whole job on 1 bad row!); false returns STRUCT<response, errorMessage> (NOT .result!)
>   ) AS ai_result
> FROM prod.bronze.feedback_messages;
>
> -- 2. Zero-config built-in AI functions for PDFs/invoices stored in a UC Volume
> CREATE OR REPLACE TABLE prod.silver.invoices_parsed AS
> WITH parsed AS (
>   SELECT path, ai_parse_document(content) AS doc     -- parses PDF/document bytes into structured layout/VARIANT
>   FROM READ_FILES('/Volumes/prod/raw/invoices/', format => 'binaryFile')
> )
> SELECT
>   path,
>   ai_classify(CAST(doc AS STRING), ARRAY('invoice', 'receipt', 'contract')) AS doc_type,
>   ai_extract(CAST(doc AS STRING), ARRAY('vendor_name', 'total_amount'))     AS fields,
>   ai_mask(CAST(doc AS STRING), ARRAY('email', 'phone_number'))              AS masked_text
> FROM parsed;
> ```

> [!question]- Spot the Bug / Quick Self-Check (Multi-Topic Scenarios)
> 1. **Photon Fallback + `None` Crash:** An engineer wraps a simple `if region == 'US': return 'NA'` rule in a classic PySpark Python UDF and applies it to a 2B-row Photon-enabled job. What are the **two** performance impacts and one runtime risk?
> 2. **UC Python UDF Secrets + Permissions:** A SQL DDL creates a UC Python UDF with `SECRETS (prod.sec.tok)` and omits `environment_version` (or uses workspace scope syntax `'scope:key'`), then an admin grants callers `READ VOLUME` on the wheel's volume and `READ SECRET` on the secret in addition to `EXECUTE`. What fails, and what grants are unnecessary?
> 3. **Pandas UDF Reload Overhead:** A team runs a scikit-learn model inside a plain `@pandas_udf("double") def pred(x: pd.Series) -> pd.Series:` that calls `pickle.load(...)` inside the function body on 500M rows with Arrow batch size `10000`. Why is it slow and what's the fix?
> 4. **Batch `ai_query` Cost + Crash:** An engineer creates a *standard SQL View* calling `ai_query('databricks-meta-llama-3-1-8b-instruct', text, responseFormat => '...')` without `failOnError => false` and exposes it to 20 dashboards. Identify both major issues.
> 5. **Shared Sandbox Leakage:** A UC Python UDF writes temporary scratch files to `/tmp/work.txt` and mutates `os.environ` without specifying `STRICT ISOLATION`. It passes unit tests individually but produces corrupted results in production concurrency. Why?
>
> > [!success]- Reveal Fixes
> > 1. **`[SUBOPTIMAL: Cost + Latency]`** — Row-by-row JVM ↔ Python pickle serialization AND **Photon fallback** to JVM (paying Photon DBUs without vectorization). **`[ERROR]`** — Crashes if `region` is `None` unless guarded. Fix: use a built-in Spark expression or **UC SQL UDF**.
> > 2. **`[ERROR]`** — `SECRETS (...)` requires 3-level Unity Catalog secret names (`catalog.schema.secret_name`, fetched via `from databricks.secrets import get`), **`environment_version = '6'`** (or higher; **DBR 19+ Standard access mode** on Classic), and **`READ SECRET`** for the **UDF owner** at creation time. Granting *callers* `READ VOLUME` or `READ SECRET` is **unnecessary** — callers only need `USE CATALOG`, `USE SCHEMA`, and `EXECUTE` on the UDF.
> > 3. **`[SUBOPTIMAL: Memory / Latency]`** — `pickle.load(...)` executes on **every Arrow batch** (50,000+ times!). Fix: switch to an **Iterator Pandas UDF** (`Iterator[pd.Series] -> Iterator[pd.Series]`) so the model loads once per **partition**.
> > 4. **(1) `[SUBOPTIMAL: Cost + Latency]`** — A live SQL View re-invokes the LLM on every dashboard refresh (materialize once into a Delta table or Streaming Table). **(2) `[ERROR]`** — Default `failOnError => true` aborts the entire query on 1 malformed output/rate limit; pass `failOnError => false` and handle the returned **`STRUCT`** error field.
> > 5. **`[SILENT BUG]`** — By default, UC Python UDFs with the same owner/session share a reusable isolation sandbox to save memory. Add **`STRICT ISOLATION`** whenever a UDF uses `eval()`/`exec()`, writes local files, or modifies globals/env vars.

## Sources

1. [User-defined functions (UDFs) in Unity Catalog (Python)](https://docs.databricks.com/aws/en/udf/unity-catalog)
2. [Query AI models using `ai_query`](https://docs.databricks.com/aws/en/large-language-models/ai-query-batch-inference)
3. [Built-in AI Functions reference](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_classify)
4. Internal links: [[01 - Access Control & Permission Inheritance]] · [[04 - Databricks REST API & SDK]] · [[01 - System Tables]]
