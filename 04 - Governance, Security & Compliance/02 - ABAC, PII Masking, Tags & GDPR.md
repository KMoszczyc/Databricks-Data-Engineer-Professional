---
exam_sections: [6, 7]
priority: 2
status: complete
tags: [databricks, de-pro, abac, pii, gdpr, governance, governed-tags, masking]
---

# ABAC, PII Masking, Tags & GDPR

## Universal Rules (Memorize First)

1. **ABAC Scales Centrally via Governed Tags (Fail-Closed):** Define **one** `CREATE POLICY` (`ROW FILTER` or `COLUMN MASK`) at the **`METASTORE`**, **`CATALOG`**, **`SCHEMA`**, or **`TABLE`** level targeting **governed tags** (`has_tag` / `has_tag_value`). It automatically protects all current and future child tables, **table owners cannot override it**, and it **fails closed (`[ERROR]`)** on older runtimes (< DBR 16.4) or broken UDFs/tags.
2. **Exact ABAC DDL Clause Contrast:** `ROW FILTER` policies have **no `ON COLUMN`** and pass arguments via **`USING COLUMNS (alias)`**. `COLUMN MASK` policies **require `ON COLUMN alias`** — and also accept an optional trailing **`USING COLUMNS (arg, ...)`** for multi-arg masking UDFs (**omitting `ON COLUMN`** is the **`[ERROR]`**).
3. **Governed Tags Require Dual Permission:** Standard tags require only `APPLY TAG` on the object. **Governed tags** require `APPLY TAG` on the object **AND `ASSIGN` on the governed tag** (stops unauthorized users from removing or spoofing security tags).
4. **Pseudonymization ≠ Unsalted Hashing:** Plain `sha2(ssn, 256)` on low-entropy PII (SSNs, phone numbers, emails) is trivially reversible via rainbow tables (`[SILENT BUG]` / Compliance failure). Use **salted hashing** (`sha2(concat(col, secret_salt), 256)`) for one-way joins or **vault tokenization** when authorized reversal is required.
5. **GDPR Right-to-Erasure Is Multi-Step:** `DELETE` / `MERGE` alone leaves PII inside historical Parquet files and Deletion Vector bitmaps! Execute: **(1)** `DELETE` across Bronze/Silver/Gold → **(2)** `REORG TABLE ... APPLY (PURGE)` (if DVs enabled) → **(3)** `VACUUM` past retention → **(4)** propagate to downstream CDF / Streaming Tables / Materialized Views (and raw cloud landing zones!).

---

## Tier 1: Must Know

### Decision Matrix A: Row & Column Security Architecture Picker

| Mechanism | Scales to 500+ Future Tables? | Can Table Owner Bypass? | Metric View `materialization` Compatible? | Best Exam Use Case |
| :--- | :--- | :--- | :--- | :--- |
| **Catalog/Schema ABAC Policy + Governed Tags** *(Exam Default)* | **Yes** (auto-applies when tag is present) | **No** (centrally enforced) | **`[ERROR]`** (blocks materialization on source tables) | Enterprise-scale PII masking & regional row filters |
| **Manual Per-Table `SET ROW FILTER` / `SET MASK`** | No (must `ALTER` every table) | Yes (owner/MANAGE can alter) | **`[ERROR]`** | One-off legacy table protection |
| **Dynamic Views** | No (duplicates every base table) | Consumers lack base-table access | N/A | Simple sharing / backwards compat (note: owner privileges trap) |

### Decision Matrix B: Anonymization & Pseudonymization Technique Picker

| Technique | Reversible? | Preserves Joins? | Data Type | Exam Example & Compliance Caveat |
| :--- | :--- | :--- | :--- | :--- |
| **Suppression / Redaction** | No | No | Structured | Return `NULL` or `'***-**-****'` — safest for non-privileged BI |
| **Generalization / Bucketing** | No | Coarse only | Structured | Age `34` → `'30-39'`, ZIP `94107` → `'941**'` (reduces re-identification risk) |
| **Salted Cryptographic Hash** | No *(one-way)* | **Yes** (same salt) | Structured | `sha2(concat(email, secret_salt), 256)` — **`[SILENT BUG]`** if unsalted! |
| **Tokenization (Vault)** | **Yes** *(restricted)* | **Yes** (deterministic) | Structured | Replace SSN with UUID token stored in isolated vault table (delete row for GDPR crypto-shred!) |
| **`ai_mask(text, entities)`** | No | No | **Unstructured text** | Redacts names/emails/phones inside free-form tickets, PDFs, call transcripts (persist to Delta!) |

### Decision Matrix C: Cross-Feature Security Collision Matrix (Row Filters, Column Masks & ABAC)

| Feature / Operation | Manual Per-Table Filter / Mask | ABAC Policy *(Caller Matched)* | ABAC Policy *(Principal in `EXCEPT`)* | Exam Why & Workaround |
| :--- | :--- | :--- | :--- | :--- |
| **Batch `SELECT` & Unmaterialized Metric View** | Allowed (filtered/masked) | Allowed on **DBR 16.4+ / Serverless** (`[ERROR]` fail-closed on older DBR) | Allowed (unfiltered raw rows) | Metric View `SELECT` uses owner grant, while base-table filters/masks evaluate as **querying user**. |
| **Metric View `materialization:`** | **`[ERROR]`** Blocked | **`[ERROR]`** Blocked | **`[ERROR]`** Blocked *(any policy on source table blocks it)* | Cannot bake one identity's masked data into shared physical MV files. |
| **Streaming (`spark.readStream`) & Legacy CDF** | **`[ERROR]`** Blocked (`UNSUPPORTED_FEATURE`) | **`[ERROR]`** Blocked | **Allowed** *(caller must be in `EXCEPT` for **every** policy on table!)* | Exempt trusted ETL Service Principal via `EXCEPT` on ABAC policies, or run streaming Bronze → Silver before applying Gold masks (manual per-table masks have no `EXCEPT`). |
| **Automatic CDF (`table_changes` w/ Row Tracking)** | **`[ERROR]`** Blocked | **`[ERROR]`** Blocked (`DELTA_READ_TIME_CDC_NOT_SUPPORTED...`) | **Allowed** *(caller must be in `EXCEPT` for **every** policy on table!)* | Exempt trusted CDC ETL Service Principal via `EXCEPT`. |
| **Delta Sharing (`OpenSharing`)** | **`[ERROR]`** Blocked | **`[ERROR]`** Blocked *(unless share owner in `EXCEPT`)* | **Allowed — `[SILENT BUG]`** *(recipient sees **unmasked** raw data!)* | Recipient must enforce local policies, or share a pre-filtered view/table. |
| **Time Travel (`VERSION AS OF`) & `CLONE`** | **`[ERROR]`** Blocked | **`[ERROR]`** Blocked | Allowed for exempt principal (ABAC) | Prevents bypassing masks by reading historical table versions. |
| **Path Access & Python `DeltaTable.forName/forPath`** | **`[ERROR]`** Blocked | **`[ERROR]`** Blocked | Use SQL `MERGE INTO` / `spark.table()` | Direct file paths & `DeltaTable` Python APIs cannot bypass UC SQL policy layer. |
| **SQL `MERGE` / `UPDATE` / `DELETE`** | Allowed (**`[ERROR]`** if UDF has subqueries/aggs/windows/non-determinism, or partition col < DBR 17.2) | Same | Full DML allowed | Keep policy UDFs simple deterministic scalar SQL expressions. |

### Core Exam Traps

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **ABAC vs. Per-Table Masks at Scale** | Running `ALTER COLUMN SET MASK` on 300 existing tables or creating duplicate dynamic views | Define **one** `CREATE POLICY` on Metastore/Catalog/Schema matching a **governed tag** (`'pii'`) | **`[SUBOPTIMAL: Ops]`** + **`[SILENT BUG]`** — Per-table commands miss *future* tables automatically created later and let table owners alter/drop masks. |
| **ABAC DDL Clause Trap** | Omitting `ON COLUMN` on a `COLUMN MASK`, using `ON COLUMN` on a `ROW FILTER`, or raw col name instead of `AS alias` | `ROW FILTER`: `MATCH COLUMNS ... AS a USING COLUMNS (a)`<br>`COLUMN MASK`: `MATCH COLUMNS ... AS a ON COLUMN a` *(+ optional `USING COLUMNS (a, extra)`)* | **`[ERROR]`** *(DDL syntax validation)* — Exact clause pairing and alias match are strictly enforced. Optional `WHEN has_tag(...)` defaults to `TRUE` for all tables in scope. |
| **Standard vs. Governed Tags** | Tying ABAC policies to free-form standard tags | Create **Account-level Governed Tags** with restricted `ASSIGN` grants and allowed value lists | **`[SILENT BUG]`** *(security bypass)* — Anyone with `APPLY TAG` can mistype or strip an ungoverned tag! |
| **Unsalted Hashing on Low-Entropy PII** | `sha2(ssn, 256)` or `md5(email)` without a secret salt | Use **salted SHA-256** (salt stored in secrets) or **vault tokenization** | **`[SILENT BUG]`** *(compliance failure)* — ~1B SSNs and common emails are trivially cracked via rainbow tables if unsalted. |
| **GDPR Incomplete Purge** | Running `DELETE FROM users WHERE id = 42` on a DV-enabled Delta table and stopping | Run `DELETE` → **`REORG TABLE ... APPLY (PURGE)`** → **`VACUUM`** (past retention window) | **`[SILENT BUG]`** *(lingering PII)* — `DELETE` with Deletion Vectors only *logically* hides rows; PII remains physically in Parquet files, time travel, and CDF until purged + `VACUUM`ed! |
| **Streaming Deletes & GDPR Propagation** | Plain `spark.readStream` on a table receiving GDPR `DELETE` commits | Use `readChangeFeed=true` + downstream `AUTO CDC` (`APPLY AS DELETE`), or refresh downstream Materialized Views | **`[ERROR]`** *(runtime)* — Default `readStream` fails on non-append `DELETE`/`MERGE` commits (and **`[SILENT BUG]`**: MVs retain stale PII until refreshed). |

> [!info]- Deep Dive: Why ABAC Fails Closed (Single-Policy Resolution, DBR 16.4+ Enforcement & Medallion Placement)
> - **Fail-Closed Single-Policy Rule:** Unity Catalog refuses to guess execution order when two **distinct** row filters apply to the same `(user, table)` or two distinct masks apply to the same `(user, column)`. Even if both UDFs return identical output, UC blocks the query (`UC_ABAC_MULTIPLE_ROW_FILTERS` / `MULTIPLE_MASKS`). Always verify effective policies with **`SHOW EFFECTIVE POLICIES ON TABLE ...`** and separate overlapping scopes with `TO`, `EXCEPT`, `WHEN`, or distinct governed tags.
> - **Why ABAC Belongs on Gold / Curated Layers (or Exempts ETL SPs):** Placing masks on raw Bronze/Silver tables blocks `readStream`, legacy CDF, and Automatic CDF unless your ETL Service Principal is listed in `EXCEPT` for *every* policy on the table. On Delta Sharing, putting the share owner in `EXCEPT` **bypasses the mask for recipients** — prefer sharing pre-filtered views or tables.

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Compliant Batch & Streaming PII Architecture** | Letting downstream ML/Gold tables ingest cleartext PII directly | Strip/mask/tokenize PII at the **Bronze → Silver boundary**; isolate raw PII in a restricted Bronze/Vault catalog with short TTL | **`[SUBOPTIMAL: Blast Radius]`** — Minimizes copies of cleartext PII needing GDPR erasure. |
| **UC Tags & Comments (Section 7)** | Undocumented tables/columns hurting discoverability and Genie SQL accuracy | Apply `COMMENT ON CATALOG/SCHEMA/TABLE`, column `COMMENT`s, and `SET TAGS`; query via `system.information_schema.table_tags` / `column_tags` | **`[SUBOPTIMAL: Discoverability / AI Accuracy]`** — Improves Catalog Explorer search, lineage context, and AI/Genie semantic accuracy (stewards can review AI-generated comments). |
| **Group Check Inside Mask/Filter UDFs** | Calling legacy `is_member('pii_readers')` inside a UC SQL UDF | Always use **`is_account_group_member('pii_readers')`** | **`[SILENT BUG]`** — Legacy `is_member()` checks workspace-local groups and fails for account-level UC groups! |
| **Dropping Mask UDF & Metric View Conflict** | Dropping a manual mask/filter UDF before detaching it, or materializing a Metric View over ABAC tables | Detach filter/mask before dropping UDF; avoid `materialization` on Metric Views over ABAC/masked source tables | **`[ERROR]`** — Both break queries/materialization immediately (see [[01 - Access Control & Permission Inheritance]], [[04 - Data Modeling & Metric Views]]). |

> [!info]- Deep Dive: Complete Physical Lifecycle of a GDPR Right-to-Erasure Request (6 Places PII Hides + Crypto-Shredding)
> 1. **Raw cloud landing files** (S3/ADLS/GCS/Volumes) — Delta `VACUUM` never touches them; enforce bucket lifecycle TTL or Auto Loader `cleanSource`.
> 2. **Soft-deleted rows behind Deletion Vectors** — `DELETE` leaves PII bytes inside Parquet until **`REORG TABLE ... APPLY (PURGE)`** rewrites those files.
> 3. **Historical Parquet & `_change_data` (CDF) files** — remain readable via time travel until **`VACUUM`** runs past `deletedFileRetentionDuration` (default `7 days`).
> 4. **`_delta_log` JSON min/max stats** — boundary values linger for `delta.logRetentionDuration` (default `30 days`).
> 5. **`DEEP CLONE` backups & DR replicas** — independent file copies require their own purge pass.
> 6. **Downstream Streaming Tables & Materialized Views** — propagate `DELETE` via CDF `AUTO CDC` (`APPLY AS DELETE`) and refresh MVs.
> - **Crypto-Shredding Shortcut:** Replacing PII across petabyte fact tables with deterministic UUID tokens mapped in one isolated **vault table** lets you satisfy GDPR erasure by deleting **1 row in the vault** — rendering historical tokens irreversible without rewriting years of facts!

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **Inspecting ABAC Policies** | Non-admin running `SHOW POLICIES ON CATALOG prod` / `DESCRIBE POLICY ...` | Grant **`READ METADATA`** on metastore/catalog/schema | **`[ERROR]`** *(permission denied)* — Recall `ALL PRIVILEGES` does **not** include `READ METADATA` ([[01 - Access Control & Permission Inheritance]]). |
> | **Multiple Overlapping Policies** | Two distinct ABAC policies (or ABAC + manual filter/mask) matching the same `(user, table)` or `(user, column)` | Run **`SHOW EFFECTIVE POLICIES ON TABLE ...`** and partition scopes with `TO` / `EXCEPT` / `WHEN` / governed tags | **`[ERROR]`** *(fail-closed)* — Unity Catalog allows at most **1 distinct row filter per `(user, table)`** and **1 distinct mask per `(user, column)`** (unless resolving to the **exact same UDF + args**); distinct conflicts fail with `UC_ABAC_MULTIPLE_ROW_FILTERS` / `MULTIPLE_MASKS` — they do **NOT** combine via `AND`! |
> | **Raw Cloud Landing Files & Checkpoints** | Running Delta `VACUUM` expecting raw JSON/CSV landing files to vanish | Apply cloud object lifecycle TTL rules or Auto Loader `cleanSource="DELETE"` / `"MOVE"` on landing zones | **`[SILENT BUG]`** *(lingering PII)* — Delta `VACUUM` only cleans table storage — never raw upstream landing files! |
> | **`logRetentionDuration` vs. `deletedFileRetentionDuration`** | Forgetting `_delta_log` JSON retains commit metadata & stats for `30 days` | Tune `'delta.logRetentionDuration'` (default `30 days`) alongside `'delta.deletedFileRetentionDuration'` (default `7 days`) | **`[SILENT BUG]`** *(stats leakage)* — Min/max column statistics in `_delta_log` can retain boundary values if not rotated per compliance policy. |

---

> [!example]- Governed Tags, UC Mask/Filter UDFs, ABAC `CREATE POLICY` & Discoverability Comments
> ```sql
> -- 1. UC SQL Masking & Row Filter UDFs (use is_account_group_member, NEVER legacy is_member!)
> CREATE OR REPLACE FUNCTION prod.sec.redact_ssn(ssn STRING)
> RETURNS STRING
> RETURN CASE
>   WHEN is_account_group_member('pii_authorized') THEN ssn
>   ELSE CONCAT('***-**-', RIGHT(ssn, 4))             -- partial suppression (preserves last 4 only)
> END;
>
> CREATE OR REPLACE FUNCTION prod.sec.filter_eu_region(region STRING)
> RETURNS BOOLEAN
> RETURN CASE
>   WHEN is_account_group_member('eu_compliance') THEN TRUE
>   ELSE region != 'EU'
> END;
>
> -- 2. ABAC COLUMN MASK policy (ON COLUMN <alias> REQUIRED; optional trailing USING COLUMNS (...) for extra UDF args)
> CREATE POLICY mask_pii_ssn_policy
> ON CATALOG prod                                     -- scope: METASTORE | CATALOG | SCHEMA | TABLE (cascades to ALL current & future tables!)
> COLUMN MASK prod.sec.redact_ssn
> TO `account users`
> EXCEPT `etl_cdc_sp`                                 -- optional: exempt trusted ETL/Auto-CDF SP (note: exempting share owner exposes raw rows!)
> FOR TABLES
> -- WHEN has_tag('contains_pii')                     -- optional table-level filter (default: TRUE for all tables in scope)
> MATCH COLUMNS has_tag_value('pii', 'ssn') AS ssn_col -- governed tag match (also: has_tag('pii'))
> ON COLUMN ssn_col;                                  -- REQUIRED alias from MATCH COLUMNS (optional: USING COLUMNS (ssn_col, extra_col))
>
> -- 3. ABAC ROW FILTER policy (NO ON COLUMN — uses USING COLUMNS (<alias>)!)
> CREATE POLICY restrict_eu_rows_policy
> ON SCHEMA prod.silver
> ROW FILTER prod.sec.filter_eu_region
> TO `account users`
> FOR TABLES
> MATCH COLUMNS has_tag_value('data_residency', 'region') AS reg_col
> USING COLUMNS (reg_col);                            -- ROW FILTER uses USING COLUMNS(...), NOT ON COLUMN!
>
> -- Audit effective policies on a table (diagnoses UC_ABAC_MULTIPLE_ROW_FILTERS / MULTIPLE_MASKS conflicts!)
> SHOW EFFECTIVE POLICIES ON TABLE prod.silver.customers;
>
> -- 4. Section 7 Discoverability: tags (governed tags need APPLY TAG + ASSIGN!) & comments
> COMMENT ON TABLE prod.silver.customers IS 'Golden customer records; PII columns masked via ABAC governed tags.';
> ALTER TABLE prod.silver.customers
>   ALTER COLUMN ssn SET TAGS ('pii' = 'ssn');        -- automatically triggers mask_pii_ssn_policy!
> ALTER TABLE prod.silver.customers
>   ALTER COLUMN ssn COMMENT 'Masked SSN (last 4 visible to non-pii_authorized users).';
> ```

> [!example]- Pseudonymization (Salted Hash, Generalization, `ai_mask`) & End-to-End GDPR Purge
> ```sql
> -- 1. Anonymization / pseudonymization transformations (Silver layer)
> SELECT
>   sha2(CONCAT(email, secret('prod_scope', 'pii_salt')), 256) AS email_hash,  -- salted SHA-256 (defeats rainbow tables!)
>   CONCAT(LEFT(postal_code, 3), '**')                         AS zip_generalized,  -- generalization
>   CASE WHEN age < 30 THEN '18-29' WHEN age < 50 THEN '30-49' ELSE '50+' END AS age_band,
>   ai_mask(support_note, ARRAY('email', 'phone_number', 'person')) AS safe_note  -- unstructured text PII redaction
> FROM prod.bronze.customers_raw;
>
> -- 2. End-to-end GDPR Right-to-Erasure purge on a Deletion-Vector-enabled Delta table
> DELETE FROM prod.silver.customers WHERE customer_id = 42;
>
> -- Step A: Rewrite Parquet files containing soft-deleted rows marked in Deletion Vectors!
> REORG TABLE prod.silver.customers APPLY (PURGE);    -- physically removes DV-deleted rows & dropped columns
>
> -- Step B: Remove unreferenced historical files once retention window expires
> -- Defaults: deletedFileRetentionDuration='7 days' (168h), logRetentionDuration='30 days' (_delta_log stats!)
> VACUUM prod.silver.customers RETAIN 168 HOURS;
>
> -- Step C: Propagate deletion to downstream Gold MVs / Streaming Tables (via CDF + AUTO CDC APPLY AS DELETE)
> --         and enforce lifecycle TTL on raw cloud landing files (VACUUM does NOT delete raw JSON/CSV!)
> ```

> [!question]- Spot the Bug / Quick Self-Check (Multi-Topic Scenarios)
> 1. **Scaling PII Masking Across 400 Tables:** A team wants one centrally managed rule to mask any column tagged `'pii'` across 400 existing and all *future* tables so table owners cannot disable it. Someone proposes (a) per-table `ALTER COLUMN SET MASK`, (b) dynamic views, or (c) an ABAC policy keyed on a *standard* tag. What is wrong with each?
> 2. **ABAC Policy DDL Errors:** An engineer writes `CREATE POLICY mask_email ON SCHEMA prod.silver COLUMN MASK prod.sec.mask_fn TO \`account users\` FOR TABLES MATCH COLUMNS has_tag('pii') AS email_col USING COLUMNS (email_col);` where `mask_fn` calls `is_member('pii_team')`. Identify **both** bugs.
> 3. **Unsalted Hashing Compliance Failure:** To pseudonymize SSNs for analytics joins, a developer stores `sha2(ssn, 256)` in Gold with no salt. Why does this fail privacy/GDPR review, and what are the two compliant alternatives?
> 4. **Incomplete GDPR Right-to-Erasure:** A team runs `DELETE FROM prod.silver.users WHERE user_id = 99;` on a table with Deletion Vectors enabled and marks the GDPR ticket closed — without touching `REORG`, `VACUUM`, downstream Materialized Views, or raw landing JSON files. List **all four** places where user 99's PII still lives.
> 5. **Governed Tag Permission & Policy Audit:** A steward has `APPLY TAG` on catalog `prod` (cannot assign governed tag `'pii'`), and an auditor has `ALL PRIVILEGES` on `prod` (cannot run `SHOW POLICIES`). Which exact missing privilege fixes each?
>
> > [!success]- Reveal Fixes
> > 1. **(a) `[SUBOPTIMAL]` + `[SILENT BUG]`** — Misses future tables and lets table owners alter/drop masks. **(b) `[SUBOPTIMAL]`** — Duplicates 400 base tables. **(c) `[SILENT BUG]`** — Standard tags lack `ASSIGN` guardrails; use an **ABAC policy** keyed on an **account-level Governed Tag**.
> > 2. **(1) `[ERROR]`** — `COLUMN MASK` policies **require `ON COLUMN email_col`** (with optional trailing `USING COLUMNS (...)` for extra args; `USING COLUMNS` alone is for `ROW FILTER` policies only). **(2) `[SILENT BUG]`** — Use **`is_account_group_member('pii_team')`**, never legacy workspace-local `is_member()`.
> > 3. **`[SILENT BUG]` / Compliance Risk:** SSNs have low entropy (~1B possible values), making unsalted SHA-256 trivially reversible via rainbow tables. Fix: **salted SHA-256** (secret salt) for one-way joins, or **deterministic vault tokenization** if authorized reversal is needed.
> > 4. **(1)** Soft-deleted row inside Parquet file behind the Deletion Vector (needs **`REORG TABLE ... APPLY (PURGE)`**). **(2)** Historical files until **`VACUUM`** runs past retention (plus `_delta_log` metadata per `logRetentionDuration`). **(3)** Downstream **Materialized Views / Streaming Tables** until refreshed / CDF `DELETE` propagated. **(4)** Raw upstream **landing JSON files** in S3/ADLS/Volumes (needs cloud TTL or Auto Loader `cleanSource`).
> > 5. Steward needs **`ASSIGN`** on the governed tag (in addition to `APPLY TAG` on the object). Auditor needs **`READ METADATA`** (remember `ALL PRIVILEGES` explicitly excludes `READ METADATA`!).

## Sources

1. [Unity Catalog Attribute-Based Access Control (ABAC) policies](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/)
2. [Governed tags in Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/tags)
3. [`REORG TABLE ... APPLY (PURGE)` & GDPR deletion](https://docs.databricks.com/aws/en/delta/vacuum)
4. Internal links: [[01 - Access Control & Permission Inheritance]] · [[04 - Data Modeling & Metric Views]] · [[01 - System Tables]] · [[03 - UDFs & AI Functions]]
