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
| **Classic Python UDF** | Row-by-row serialization, Photon fallback, or unhandled `None` | Replace with built-in SQL / UC SQL UDF / Pandas UDF; guard `if x is None: return None` | **`[SUBOPTIMAL: Execution Time + Cost]`** (pickle + Photon → JVM fallback). **`[ERROR]`** on unexpected `None` values. |
| **UC Python UDF `SECRETS` & `environment_version`** | Declaring `SECRETS (...)` with `environment_version = 'None'` or omitting version | Set **`environment_version = '6'`** inside `ENVIRONMENT (...)` | **`[ERROR]`** — `SECRETS (...)` requires `environment_version >= '6'`. On Classic compute, non-`'None'` `environment_version` requires **DBR 18.2+** (Serverless & SQL warehouses support it natively). |
| **UC Python UDF Isolation & Permissions** | Writing scratch files / calling `eval()` without `STRICT ISOLATION`, or granting callers `READ VOLUME` on wheel volume | Add `STRICT ISOLATION` when mutating state/files/env; grant callers `USE CATALOG`, `USE SCHEMA`, **`EXECUTE`** only | **`[SILENT BUG]`** — Default shared isolation reuses sandboxes across UDFs with the same owner/session (faster & lower memory, but leaks global/filesystem state). Callers do **not** need `READ VOLUME` for the UDF's `.whl`. |
| **`ai_query` Batch Failures** | Running `ai_query` over millions of rows with default `failOnError` or manual Python loops | Submit **one full-table query** with **`failOnError => false`** and **`responseFormat`** JSON schema; route error rows to DLQ | **`[ERROR]`** — Default `failOnError => true` aborts the entire job on a single malformed generation or rate limit. **`[SUBOPTIMAL: Latency]`** — Never loop row-by-row; let Spark parallelize natively. |
| **AI Function Cost Trap** | Embedding `ai_query()` / `ai_classify()` inside a standard SQL view queried repeatedly by BI | Materialize once into a Delta table (or incremental Streaming Table for new files/rows) | **`[SUBOPTIMAL: Cost + Latency]`** — A live SQL view re-invokes the LLM on every dashboard refresh. |

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **`ai_query` Return Type With `failOnError => false`** | Treating output as plain `STRING` or referencing `.result` when `failOnError => false` | Access **`res.response`** and **`res.errorMessage`** on the returned **`STRUCT<response, errorMessage>`** | **`[ERROR]` / `[SILENT BUG]`** — Adding `failOnError => false` changes the return type to **`STRUCT<response, errorMessage>`** (`.result` is a common exam distractor!). |
| **Unstructured Document Pipeline** | Running `ai_extract` directly on raw PDF binary bytes or passing a string URI to `ai_parse_document` | Chain **`ai_parse_document(content [, options])`** where `content` is `BINARY` bytes (from `READ_FILES(..., format => 'binaryFile')`) or a UC `FILE` reference → downstream `ai_classify()` / `ai_extract()` | **`[ERROR]` / `[SUBOPTIMAL]`** — `ai_parse_document` requires `BINARY` bytes (or a UC `FILE` ref), **not** a string `file_uri`. Returns structured layout/`VARIANT` from PDFs/invoices stored in UC Volumes. |
| **Python UDTFs & SQL Table Functions** | Trying to return multiple rows per input row from a scalar UDF | Use `@udtf(returnType=...)` (Python) or `CREATE FUNCTION ... RETURNS TABLE (...)` (SQL) | **`[ERROR]`** — Scalar UDFs must return 1 value per row (1-to-1). Use UDTFs/table functions for 1-to-many expansions. |
| **Streaming AI Enrichment** | Re-scoring historical rows on every batch job run | Pair Auto Loader (`cloudFiles`) on a UC Volume with a **Streaming Table** calling `ai_parse_document`/`ai_query` | **`[SUBOPTIMAL: Cost]`** — Incremental Streaming Tables invoke AI inference **exactly once** per newly arriving record/document. |
| **UC Python UDF Determinism** | Expecting Spark to cache/optimize repeated calls to a pure UC Python UDF | Declare **`DETERMINISTIC`** explicitly when output depends solely on input | **`[SUBOPTIMAL: Latency]`** — UC Python UDFs default to **`NOT DETERMINISTIC`**. |

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **Arrow Batch Memory Tuning** | Pandas UDF worker OOMs on wide columns / large text / embeddings | Lower `spark.sql.execution.arrow.maxRecordsPerBatch` (e.g., `1000` instead of default `10000`) | Large Arrow batches spike Python worker RAM (`[ERROR]` OOM). |
> | **`ai_query` in PySpark** | Calling SQL AI functions inside a PySpark pipeline | `df.withColumn("res", F.expr("ai_query('endpoint', text, failOnError => false)"))` | Reuses Databricks' native batching & retry engine inside PySpark transforms. |
> | **Other Built-in AI Functions** | Niche built-in text helpers | `ai_gen(prompt)`, `ai_fix_grammar(text)`, `ai_similarity(a, b)` | Zero-config built-ins; verify region & DBR 15.4 LTS+ support. |
> | **Serverless Egress Blocks** | UC Python UDF calling an external HTTP API fails on Serverless | Check Serverless Egress Control policies and audit `system.access.outbound_network` (`access_type = 'DENY'`) | See [[01 - System Tables]] — outbound network access from Serverless is governed separately from UC privileges. |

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
>   environment_version = '6'                          -- options: 'None' or version string; MUST be >= '6' for SECRETS! Classic requires DBR 18.2+ for non-'None'
> )
> SECRETS (
>   prod.sec.scoring_api_key                           -- 3-level Unity Catalog secret name (NOT workspace scope:key!); requires environment_version >= '6'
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
> from typing import Iterator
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
> ```

> [!example]- Production Batch `ai_query()` (`responseFormat` + `failOnError => false`) & Built-in Doc Pipeline
> ```sql
> -- 1. Batch inference persisted ONCE into a Delta table (NEVER put in a live BI view!)
> CREATE OR REPLACE TABLE prod.silver.feedback_enriched AS
> SELECT
>   message_id,
>   ai_query(
>     endpoint => 'databricks-meta-llama-3-1-8b-instruct',  -- built-in system.ai, fine-tuned, or external endpoint
>     request  => CONCAT('Classify sentiment of: ', message_body),
>     responseFormat => '{"type":"json_schema","json_schema":{"name":"sentiment","schema":{"type":"object","properties":{"sentiment":{"type":"string"},"score":{"type":"integer"}},"required":["sentiment","score"]}}}',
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
> > 2. **`[ERROR]`** — `SECRETS (...)` requires 3-level Unity Catalog secret names (`catalog.schema.secret_name`, fetched via `from databricks.secrets import get`), AND requires **`environment_version = '6'`** (or higher) inside `ENVIRONMENT (...)`. Granting callers `READ VOLUME` or `READ SECRET` is **unnecessary** — they only need `USE CATALOG`, `USE SCHEMA`, and `EXECUTE` on the UDF.
> > 3. **`[SUBOPTIMAL: Memory / Latency]`** — `pickle.load(...)` executes on **every Arrow batch** (50,000+ times!). Fix: switch to an **Iterator Pandas UDF** (`Iterator[pd.Series] -> Iterator[pd.Series]`) so the model loads once per **partition**.
> > 4. **(1) `[SUBOPTIMAL: Cost + Latency]`** — A live SQL View re-invokes the LLM on every dashboard refresh (materialize once into a Delta table or Streaming Table). **(2) `[ERROR]`** — Default `failOnError => true` aborts the entire query on 1 malformed output/rate limit; pass `failOnError => false` and handle the returned **`STRUCT`** error field.
> > 5. **`[SILENT BUG]`** — By default, UC Python UDFs with the same owner/session share a reusable isolation sandbox to save memory. Add **`STRICT ISOLATION`** whenever a UDF uses `eval()`/`exec()`, writes local files, or modifies globals/env vars.

## Sources

1. [User-defined functions (UDFs) in Unity Catalog (Python)](https://docs.databricks.com/aws/en/udf/unity-catalog)
2. [Query AI models using `ai_query`](https://docs.databricks.com/aws/en/large-language-models/ai-query-batch-inference)
3. [Built-in AI Functions reference](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_classify)
4. Internal links: [[01 - Access Control & Permission Inheritance]] · [[04 - Databricks REST API & SDK]] · [[01 - System Tables]]
