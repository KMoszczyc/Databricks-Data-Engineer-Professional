---
exam_sections: [2]
priority: 2
status: complete
tags: [databricks, de-pro, lakeflow-connect, delta-sharing, clean-rooms, federation, kinesis, pubsub]
---

# Lakeflow Connect, Sharing & Federation

## Universal Rules (Memorize First)

1. **Lakeflow Connect 4-Part Architecture:** **UC Connection** (source DB credentials) → **Ingestion Gateway** (continuous **Classic** compute reading source logs so binlog/WAL isn't truncated) → **Staging UC Volume** (managed UC Volume, *never* a foreign catalog; auto-purged after **30 days**) → **Ingestion Pipeline** (**Serverless** Lakeflow Declarative Pipeline applying SCD1/SCD2 to Delta/Streaming tables).
2. **Federation vs. Replication:** Choose **Lakehouse Federation** for read-only ad-hoc/low-volume cross-source queries (no data copied; relies on pushdown). Choose **Lakeflow Connect** when operational RDBMS tables need continuous CDC replication, low-latency Lakehouse analytics, or offloading OLTP load.
3. **Delta Sharing (`OpenSharing`) `WITH HISTORY` Rule:** Sharing tables that use **Deletion Vectors** or **Column Mapping** — or allowing recipients to run time travel, CDF, or `readStream` — **requires `WITH HISTORY`** (`ALTER SHARE ... ADD TABLE ... WITH HISTORY`) and a Delta-capable recipient reader.
4. **D2D vs. D2O & Clean Rooms:** **D2D** uses metastore `sharing_identifier` (`<cloud>:<region>:<uuid>`, zero tokens). **D2O** uses bearer-token `.share` files or **OIDC Federation** (short-lived IdP JWT → OAuth token exchange, preferred over static tokens). **Clean Rooms** execute pre-approved code in isolated serverless rooms where raw base tables are never exposed — only explicit **output tables** leave the room.
5. **Message Buses & Binary Files:** Authenticate **Kinesis** and **Pub/Sub** using **Unity Catalog `serviceCredential`** (never hardcoded cloud keys). Use Auto Loader / `read_files` with `format => 'binaryFile'` (`path`, `modificationTime`, `length`, `content`) for unstructured PDFs/images/audio.

---

## Tier 1: Must Know

### Decision Matrix A: External Data Access & Collaboration Picker

| Pattern | Data Copied? | Supports CDC / Writes? | External Party? | Latency & OLTP Impact | Best Exam Use Case |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Lakeflow Connect** *(managed CDC)* | Yes (Delta/ST) | **Yes** (CDC inserts, updates, deletes) | No (internal source DB) | Continuous / low-latency; minimal OLTP impact via log reads | Replicating SQL Server / MySQL / PostgreSQL operational tables with minimal code |
| **Lakehouse Query Federation** | **No** | Read-only | No (external DBs) | Live query latency; relies on **pushdown** (can hit OLTP!) | Ad-hoc / cross-source SQL over PostgreSQL, MySQL, Snowflake, BigQuery without ETL |
| **Lakehouse Catalog Federation** | **No** | Read-only | No (external catalogs) | Reads Parquet/Iceberg files directly (bypasses source DB CPU!) | Querying Hive Metastore, AWS Glue, or Iceberg catalogs backed by cloud storage |
| **OpenSharing (D2D / D2O)** | **No** (zero-copy) | Read-only (`SELECT` only) | **Yes** | Live Delta read via pre-signed URLs | Sharing curated tables/views/volumes with partners (D2D tokenless or D2O OIDC) |
| **Clean Rooms** | **No** (raw hidden) | Output tables only | **Yes** (multi-party) | Isolated serverless compute | Privacy-preserving joint analytics (e.g., ad attribution) without exposing raw rows |

### Decision Matrix B: Lakeflow Connect Source RDBMS CDC Prerequisites

| Source RDBMS | Required CDC Mechanism | Key Engine Parameters / Privileges | Top Exam Trap |
| :--- | :--- | :--- | :--- |
| **SQL Server** *(Azure SQL, RDS, on-prem)* | **CDC** or **Change Tracking (CT)** at DB + table level | Dedicated user with CDC/CT read privileges | **`[ERROR]` Unsupported on read replicas or secondary standby instances** — must point at primary! |
| **PostgreSQL** *(v13+)* | **Logical Replication** | `wal_level = logical` (AWS RDS/Aurora: `rds.logical_replication = 1`), `max_replication_slots`, `max_wal_senders`, replication role + `SELECT` | **`[ERROR]`** if version < 13 or WAL retention truncates slot while Gateway is stopped |
| **MySQL** *(RDS, Aurora, Azure, Cloud SQL, EC2)* | **Binary Logging (Binlog)** | `log_bin` enabled, `binlog_format = ROW`, `binlog_row_image = FULL`; `REPLICATION SLAVE`, `REPLICATION CLIENT`, `SELECT` | **`[ERROR]`** if `binlog_format` is `STATEMENT` or `MIXED` (must be **`ROW`**!) |

### Core Exam Traps

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Lakeflow Connect Gateway & Staging** | Stopping the Ingestion Gateway longer than WAL/binlog retention, or pointing staging to a foreign catalog | Keep Gateway **running continuously** (Classic compute); stage in a managed **UC Volume** (auto-purged after **30 days**); grant `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE`, `CREATE VOLUME` | **`[ERROR]`** *(sync / config failure)* — Stopped Gateway lets source DB truncate logs (requires full re-sync). Staging catalog **cannot** be a foreign catalog. |
| **Lakeflow Connect RDBMS Limitations** | Large LOBs (`>10 MiB`), newly added columns, dropped/renamed source tables, duplicate names, or MySQL `PARTIAL_JSON` | Audit LOB sizes; trigger manual **Full Refresh** when backfilling newly added columns; drop obsolete UC target tables manually; keep source table names unique across schemas | **`[SILENT BUG]`** *(silent data truncation / drift)* — (1) Single LOB values **> `10,485,760` bytes (10 MiB)** (`text`, `jsonb`, `varchar(max)`) are **silently ingested as empty `''` / empty binary** with no error! (2) Selecting a new column later does **not** backfill history until Full Refresh. (3) Dropping a source table does **not** drop the target UC table. (4) Renaming a source table in config converts the pipeline to **API-only mode**. **`[ERROR]`** — Duplicate table names across schemas in one pipeline, or MySQL `binlog_row_value_options = PARTIAL_JSON` (`INGESTION_GATEWAY_MYSQL_TABLE_SKIPPED_DUE_TO_PARTIAL_JSON`). |
| **SQL Server Read-Replica Trap** | Pointing Lakeflow Connect at a SQL Server read replica / standby to offload primary | Connect directly to the **primary** database with CDC or Change Tracking enabled | **`[ERROR]`** *(unsupported source)* — Read replicas and secondary standbys are unsupported by Lakeflow Connect SQL Server CDC. |
| **Delta Sharing + DVs / Row Filters / ABAC** | Sharing DV/column-mapped tables without `WITH HISTORY`, per-table masks, or ABAC tables | `ALTER SHARE s ADD TABLE t WITH HISTORY;` + Delta-capable recipient (DBR 14.1+ batch / 14.2+ streaming/CDF or `delta-sharing-spark` 3.1+); share curated views if masking external partners | **`[ERROR]`** *(share blocked)* — DV/column-mapped tables require `WITH HISTORY`; manual per-table Row Filters/Column Masks **block** Delta Sharing entirely; **`SELECT` is the only privilege** grantable on a share. **`[SILENT BUG]`** *(raw data exposure)* — ABAC-governed tables *can* be shared **only if the share owner is in the policy's `EXCEPT` clause**, meaning the provider's ABAC filter/mask is **not** applied to recipients! |
| **D2O Static Token vs. OIDC** | Handing long-lived static bearer tokens (`.share` files) to enterprise external consumers | Use **D2D** whenever recipient has UC metastore; use **OIDC Federation** (IdP JWT → short-lived OAuth) for D2O | **`[SUBOPTIMAL: Security]`** — Static bearer tokens increase leak/rotation risk compared to short-lived OIDC tokens. |
| **Clean Rooms Raw Access & Output Tables** | Expecting `SELECT *` on a partner's raw table, trying to append to/save views as output tables, or assuming teammates can read them | Execute pre-approved notebooks/SQL inside the isolated Serverless Clean Room and write agreed **output tables** (or a **shared output schema** if all collaborators need access) | **`[ERROR]`** *(permission/type)* — Collaborators never get direct raw read access to each other's base tables. Output tables support **tables only** (no views/volumes), are **read-only**, create a **new schema per run** (cannot append), and are capped at **100/run**. **`[SILENT BUG]`** *(expiry/access)* — Output tables **auto-expire after 30 days** and grant `SELECT` **only to the runner principal by default** (teammates need explicit `GRANT SELECT` from an admin/owner). |
| **Federation Pushdown Breakers** | Joining tables across *two different* connections, implicit type casts, or Python UDFs inside federated SQL | Confirm pushdown via **Query Profile** foreign scan node or `EXPLAIN FORMATTED` (`PushedFilters` / `PushedAggregates`); replicate hot tables via Lakeflow Connect | **`[SUBOPTIMAL: Network / Full Pull]`** — Non-pushable ops pull entire external tables over JDBC into Databricks memory and can exhaust OLTP DB CPU/connections! |
| **Pub/Sub Shared Subscription Trap** | Two independent Structured Streaming jobs reading the same Pub/Sub `subscriptionId` | Create a **dedicated Pub/Sub subscription per independent streaming query** (on the same topic) | **`[SILENT BUG]`** *(missing events)* — Pub/Sub load-balances messages across subscribers sharing a subscription, so each stream receives only a random *subset* of events! |

> [!info]- Deep Dive: Why Lakeflow Connect Splits Continuous Classic Gateway from Serverless Ingestion Pipeline
> - **Log Retention Protection (Classic Gateway):** Operational databases aggressively rotate transaction logs (WAL, MySQL binlog, SQL Server CT/CDC retention). Keeping a lightweight **continuous Classic Gateway** pulling CDC events directly into a **managed Unity Catalog Staging Volume** prevents log truncation even if downstream transformations are paused or run only once per hour.
> - **30-Day Staging Buffer & Foreign Catalog Ban:** The Staging Volume acts as an immutable, auto-purged (30-day) buffer decoupling source OLTP reads from downstream compute. Because Databricks manages internal file layout and lifecycle metadata there, a **foreign catalog cannot be used** for staging.
> - **Serverless Ingestion Pipeline:** Runs independently on demand or on a schedule using **Serverless** compute to apply SCD Type 1 or Type 2 merges into Delta Streaming Tables — avoiding paying Serverless compute 24/7 just to hold open a JDBC replication slot.

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Catalog vs. Query Federation** | Using JDBC Query Federation to read an external Glue/HMS/Iceberg table whose Parquet/Iceberg files live in S3/ADLS | Use **Catalog Federation** (Glue, HMS, or **Iceberg REST** foreign catalog reads cloud files directly via External Locations, bypassing DB compute) | **`[SUBOPTIMAL: Latency / Source Load]`** — Query Federation routes reads through an external SQL engine; Catalog Federation reads open Parquet/Iceberg storage directly. |
| **`binaryFile` Ingestion Nuances** | Expecting schema evolution on `binaryFile`, or OOMing on multi-hundred-MB PDFs | Fixed schema (`path`, `modificationTime`, `length`, `content`); use Auto Loader + `pathGlobFilter` + `cloudFiles.maxBytesPerTrigger` | **`[ERROR]`** — `text` and `binaryFile` formats do **not** support schema evolution. |
| **Kinesis & Kafka Auth / Offsets / Fan-Out** | Hardcoding AWS keys, throttling shared shard reads, or changing `startingOffsets`/`initialPosition` on an existing checkpoint | Use UC **`serviceCredential`** (DBR 16.1+; UC Connection on DBR 19+); use `consumerMode="efo"` (Enhanced Fan-Out) if multiple streams share Kinesis shards; rotate `checkpointLocation` to replay | **`[SUBOPTIMAL: Security]`** (hardcoded keys). **`[SUBOPTIMAL: Latency]`** (default `consumerMode="polling"` shares 2 MB/s/shard across consumers vs. dedicated 2 MB/s/shard push in `efo`). **`[SILENT BUG]`** — Existing checkpoints silently ignore `initialPosition` (`latest` / `trim_horizon`) and `startingOffsets` (`latest` / `earliest`). |
| **Iceberg Targets & External Reads** | Writing `AUTO CDC` or Hive `partition_cols` to a managed Iceberg pipeline table | Use **Liquid Clustering (`cluster_by`)** + Iceberg v3+ change tracking (or Delta ST + **UniForm** for `AUTO CDC`!) | **`[ERROR]`** — See [[01 - Lakeflow Declarative Pipelines]] and [[04 - Data Modeling & Metric Views]]. |
| **UC Privilege Separation** | Mixing up who needs `CREATE CONNECTION`, `CREATE FOREIGN CATALOG`, `CREATE SHARE`, `CREATE RECIPIENT`, `ACCESS` | Reference exact dual-securable grant matrix in [[01 - Access Control & Permission Inheritance]] | **`[ERROR]`** *(if missing either securable)* — Zero duplicated grant tables; keep UC grants in Domain 4. |

> [!info]- Deep Dive: Delta Sharing Protocol Under the Hood (Pre-Signed URLs, `WITH HISTORY`, DVs & ABAC `EXCEPT` Caveat)
> - **Zero-Copy Pre-Signed URLs:** When a recipient queries a shared table, the Databricks sharing server authenticates the request, checks the share's `SELECT` grant, and returns **short-lived pre-signed cloud storage URLs** pointing directly to the underlying Parquet files — so data bytes stream straight from cloud storage to the recipient (no provider compute required for plain tables).
> - **Why `WITH HISTORY` Matters:** Legacy Delta Sharing clients only understand flat Parquet file lists. Enabling **Deletion Vectors** or **Column Mapping** means a raw Parquet file can contain soft-deleted rows or physical column IDs that only a **Delta protocol reader** can interpret. Adding the table **`WITH HISTORY`** exposes the `_delta_log` metadata so Delta-capable recipients (DBR 14.1+/14.2+ or `delta-sharing-spark` 3.1+) can decode DVs, column mapping, time travel, CDF, and `readStream` accurately.
> - **Why ABAC `EXCEPT` Exposes Raw Data:** Because external recipients do not run inside the provider's identity boundary, the provider's ABAC row filter/mask cannot evaluate per-recipient user attributes on raw base-table files. Requiring the share owner to appear in `EXCEPT` ensures sharing never silently leaks policy-enforced tables — and warns you that the **recipient sees unfiltered rows** unless they apply their own local policies or you share a pre-filtered **dynamic view** instead.

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **Sharing Views, Volumes & Models** | Sharing a Dynamic View to an external non-Databricks client | Views require D2D or serverless-filtered sharing; recipients never need `SELECT` on underlying provider base tables | **`[SUBOPTIMAL: Cost]`** — Provider owns compute filtering when sharing views across recipients. |
> | **Clean Room Cost Attribution** | Attributing Serverless Clean Room DBUs per partner/notebook | Join `system.access.clean_room_events` to `system.billing.usage` via `usage_metadata.central_clean_room_id` | **`[SILENT BUG]`** *(unattributed cost)* — See [[01 - System Tables]] for billing join pattern. |
> | **Lakeflow Connect SCD Modes** | Preserving full history vs. latest state in replicated RDBMS tables | Select SCD Type 1 (overwrite/delete) or **SCD Type 2** in the Ingestion Pipeline configuration + column include/exclude lists | **`[SUBOPTIMAL: Ops]`** — Avoids hand-coding `AUTO CDC` pipelines for standard RDBMS tables. |

---

> [!example]- Delta Sharing (`WITH HISTORY`, D2D vs. D2O OIDC) & Lakehouse Federation (SQL)
> ```sql
> -- 1. Delta Sharing Provider: add a Deletion-Vector / column-mapped table WITH HISTORY
> CREATE SHARE IF NOT EXISTS partner_sales_share;
> ALTER SHARE partner_sales_share
>   ADD TABLE prod.gold.orders
>   WITH HISTORY;                                      -- default: WITHOUT HISTORY (fails on DVs/column mapping; blocks time travel/CDF/readStream!)
>
> -- D2D Recipient: tokenless via target metastore sharing_identifier (<cloud>:<region>:<uuid>)
> CREATE RECIPIENT IF NOT EXISTS partner_dbx
>   USING ID 'aws:us-east-1:12345678-abcd-efgh-ijkl-9876543210ab';
>
> -- D2O Recipient (Bearer Token): omit USING ID -> generates one-time activation link (.share file)
> CREATE RECIPIENT IF NOT EXISTS partner_open;
> DESCRIBE RECIPIENT partner_open;                     -- retrieve activation_link (rotate leaked tokens via ALTER RECIPIENT ... ROTATE TOKEN)
> -- Prefer D2O OIDC Federation over long-lived static bearer tokens (configured via UI/CLI/REST API with IdP policy: Issuer, Subject claim, Subject, Audiences)
>
> -- Grant access: SELECT is the ONLY privilege grantable on a share!
> GRANT SELECT ON SHARE partner_sales_share TO RECIPIENT partner_dbx;
> GRANT SELECT ON SHARE partner_sales_share TO RECIPIENT partner_open;
>
> -- Recipient side (D2D): mount share as a read-only Unity Catalog catalog
> CREATE CATALOG IF NOT EXISTS shared_partner_sales
>   USING SHARE provider_org.partner_sales_share;
>
> -- 2. Lakehouse Query Federation: UC Connection + Foreign Catalog (pushdown enabled for single-connection queries)
> CREATE CONNECTION IF NOT EXISTS pg_orders_conn
>   TYPE postgresql
>   OPTIONS (
>     host 'orders-db.internal',
>     port '5432',
>     user secret('prod_scope', 'pg_user'),            -- store credentials safely (never plaintext!)
>     password secret('prod_scope', 'pg_password')
>   );
>
> CREATE FOREIGN CATALOG IF NOT EXISTS fed_pg_orders
>   USING CONNECTION pg_orders_conn
>   OPTIONS (database 'orders_prod');                  -- users only need USE CATALOG/SCHEMA + SELECT on foreign catalog!
> ```

> [!example]- Kinesis (`serviceCredential`), Pub/Sub & Incremental `binaryFile` Auto Loader
> ```python
> # 1. Amazon Kinesis via Unity Catalog Service Credential (DBR 16.1+; never hardcode AWS keys!)
> kinesis_df = (
>     spark.readStream
>     .format("kinesis")
>     .option("streamName", "clickstream-prod")
>     .option("serviceCredential", "kinesis_prod_cred")  # requires GRANT ACCESS ON SERVICE CREDENTIAL
>     .option("region", "us-east-1")
>     .option("initialPosition", "latest")               # default: latest; options: latest | trim_horizon | at_timestamp (ignored after checkpoint!)
>     # .option("consumerMode", "polling")               # default: polling (shared 2 MB/s/shard); "efo" = dedicated 2 MB/s/shard push
>     .load()
> )
>
> # 2. Google Cloud Pub/Sub via Unity Catalog Service Credential (DBR 16.1+; separate subscriptionId per independent stream!)
> pubsub_df = (
>     spark.readStream
>     .format("pubsub")
>     .option("subscriptionId", "orders-sub-job-a")      # unique per independent consumer to avoid load-balanced splits!
>     .option("topicId", "orders-topic")
>     .option("projectId", "my-gcp-project")
>     .option("serviceCredential", "pubsub_prod_cred")   # requires GRANT ACCESS ON SERVICE CREDENTIAL
>     .load()
> )
>
> # 3. Incremental binaryFile ingestion via Auto Loader (PDFs/images/audio -> feeds ai_parse_document!)
> # Fixed schema: path (STRING), modificationTime (TIMESTAMP), length (LONG), content (BINARY)
> pdf_df = (
>     spark.readStream
>     .format("cloudFiles")
>     .option("cloudFiles.format", "binaryFile")         # NO schema evolution supported for binaryFile/text
>     .option("pathGlobFilter", "*.pdf")                 # suffix filter (load() only filters prefixes)
>     .option("cloudFiles.maxBytesPerTrigger", "5g")     # soft cap protecting against OOM on huge PDF backfills
>     .load("/Volumes/prod/raw/invoices/")
> )
> ```
>
> ```sql
> -- SQL Streaming Table equivalent for Pub/Sub
> CREATE OR REFRESH STREAMING TABLE prod.bronze.pubsub_orders
> AS SELECT * FROM STREAM read_pubsub(
>   subscriptionId => 'orders-sub-job-a',
>   topicId => 'orders-topic',
>   projectId => 'my-gcp-project',
>   serviceCredential => 'pubsub_prod_cred'
> );
>
> -- SQL Streaming Table equivalent for binaryFile (Auto Loader under the hood)
> CREATE OR REFRESH STREAMING TABLE prod.bronze.raw_invoices
> AS SELECT path, modificationTime, length, content
> FROM STREAM read_files(
>   '/Volumes/prod/raw/invoices/',
>   format => 'binaryFile',                              -- fixed 4-column schema; feed `content` into ai_parse_document(content)
>   pathGlobFilter => '*.pdf'
> );
> ```

> [!question]- Spot the Bug / Quick Self-Check (Multi-Topic Scenarios)
> 1. **Lakeflow Connect SQL Server + Gateway Outage:** A team points a SQL Server Lakeflow Connect Ingestion Gateway at a **read replica**, stores its staging volume inside a **foreign catalog**, and pauses the Gateway over a 10-day holiday while DB log retention is 3 days. List **all three** `[ERROR]` conditions.
> 2. **PostgreSQL & MySQL CDC Setup:** What exact engine prerequisites fail if (a) PostgreSQL runs v12 with `wal_level = replica`, and (b) MySQL runs with `binlog_format = STATEMENT`?
> 3. **Delta Sharing + Deletion Vectors:** A provider enables Deletion Vectors on `prod.gold.orders`, runs `ALTER SHARE partner_share ADD TABLE prod.gold.orders;` (no `WITH HISTORY`), and grants `MODIFY ON SHARE`. List **both** errors.
> 4. **Lakehouse Federation Pushdown + D2O Auth:** An analyst joins a PostgreSQL foreign catalog table to a MySQL foreign catalog table using a classic Python UDF in the `WHERE` clause, while sharing outputs externally via a static `.share` bearer token emailed to a partner. What are the two issues and better designs?
> 5. **Pub/Sub Missing Events + `binaryFile` Evolution:** Two independent streaming jobs share the **same** GCP Pub/Sub `subscriptionId`, and a separate Auto Loader `binaryFile` stream sets `schemaEvolutionMode="addNewColumns"`. What happens in each?
> 6. **Lakeflow Connect Silent Truncation + ABAC Delta Sharing:** A PostgreSQL `jsonb` payload is **14 MiB** inside a Lakeflow Connect pipeline (no error thrown!), and a provider shares an ABAC-masked table with the share owner listed in `EXCEPT`. What happens in each?
>
> > [!success]- Reveal Fixes
> > 1. **(1) `[ERROR]`** — SQL Server read replicas/standbys are unsupported (connect to primary with CDC or Change Tracking). **(2) `[ERROR]`** — Staging volume **cannot** live in a foreign catalog (must be a managed UC Volume). **(3) `[ERROR]`** — Stopping the Gateway past the 3-day log retention truncates CDC logs, forcing a full re-sync.
> > 2. **(a) `[ERROR]`** — PostgreSQL requires **v13+** and **`wal_level = logical`** (`rds.logical_replication = 1` on RDS/Aurora). **(b) `[ERROR]`** — MySQL requires **`binlog_format = ROW`** and `binlog_row_image = FULL` (with `REPLICATION SLAVE` + `REPLICATION CLIENT` + `SELECT`).
> > 3. **(1) `[ERROR]`** — Deletion-Vector-enabled tables **must** be added **`WITH HISTORY`** (and read by a Delta-capable recipient, DBR 14.1+/14.2+ or `delta-sharing-spark` 3.1+). **(2) `[ERROR]`** — **`SELECT` is the ONLY privilege** that can be granted on a share (`MODIFY` does not exist on shares).
> > 4. **(1) `[SUBOPTIMAL: Network / Full Pull]`** — Cross-connection joins + Python UDFs break pushdown, pulling full tables over JDBC into Databricks memory (replicate hot tables via Lakeflow Connect or rewrite with pushable SQL). **(2) `[SUBOPTIMAL: Security]`** — Prefer **D2D** (if partner has UC) or **D2O with OIDC Federation** (short-lived IdP JWT → OAuth) over static bearer tokens.
> > 5. **(1) `[SILENT BUG]`** — Pub/Sub load-balances messages across subscribers on one subscription, so each stream gets only a subset of events (create a **separate subscription per independent stream**). **(2) `[ERROR]`** — `binaryFile` has a fixed 4-column schema and does **not** support schema evolution.
> > 6. **(1) `[SILENT BUG]`** — Lakeflow Connect silently ingests single LOB values **> 10 MiB (`10,485,760` bytes)** as empty `''` (or empty binary) with **no** pipeline error! **(2) `[SILENT BUG]`** — Listing the share owner in `EXCEPT` bypasses the provider's ABAC policy during sharing, exposing **raw unfiltered/unmasked data** to the external recipient unless the recipient applies local policies (or you share a filtered dynamic view instead).

## Sources

1. [Lakeflow Connect database connectors & prerequisites](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/)
2. [Delta Sharing (`WITH HISTORY`, DVs & OIDC Federation)](https://docs.databricks.com/aws/en/delta-sharing/)
3. [Lakehouse Federation & pushdown](https://docs.databricks.com/aws/en/query-federation/)
4. [Kinesis & `binaryFile` streaming sources](https://docs.databricks.com/aws/en/structured-streaming/kinesis)
5. Internal links: [[01 - Access Control & Permission Inheritance]] · [[01 - Lakeflow Declarative Pipelines]] · [[03 - Auto Loader]] · [[01 - System Tables]]
