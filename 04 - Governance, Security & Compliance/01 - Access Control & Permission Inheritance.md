---
exam_sections: [6, 7]
priority: 1
status: complete
tags: [databricks, de-pro, unity-catalog, access-control, acls, governance]
---

# Access Control & Permission Inheritance

## Universal Rules (Memorize First)

1. **Traversal + Inheritance:** Accessing *any* object inside a catalog requires **`USE CATALOG`** on the catalog and **`USE SCHEMA`** on the schema — `SELECT` on a table alone does nothing. Conversely, granting a privilege like `SELECT` on a catalog/schema **inherits downward** to all current and future child objects. Metastore-level privileges do **not** inherit down — with **`READ METADATA`** as the sole exception.
2. **The `ALL PRIVILEGES` trap:** `ALL PRIVILEGES` expands dynamically to include future privileges, but **never** includes **`MANAGE`**, **`READ METADATA`**, **`EXTERNAL USE SCHEMA`**, or **`EXTERNAL USE LOCATION`**.
3. **Owner vs. `MANAGE`:** Every UC object has one owner (best practice: assign ownership to an **account group**, not an individual). Granting **`MANAGE`** lets multiple non-owners grant/revoke privileges, transfer ownership, rename, and drop the object.
4. **Account groups only in UC:** Always grant UC privileges to **account-level groups** and check membership with `is_account_group_member('group')` (never legacy workspace-local `is_member()`).
5. **UC SQL `GRANT` vs. Workspace ACLs:** Data assets (tables, views, volumes, models, shares, external locations) use Unity Catalog SQL `GRANT`s; compute and orchestration assets (**Lakeflow Jobs, Pipelines, Clusters, Notebooks, Secret Scopes**) use Workspace **ACLs** (`CAN VIEW`, `CAN RUN`, `CAN MANAGE`, `IS OWNER`).

---

## Tier 1: Must Know

### Decision Matrix: Compute Access Modes & Fine-Grained Access Control (FGAC)

| Compute Mode | Isolation & Identity | Row Filters, Column Masks, Dynamic Views & ABAC | Key Exam & Production Trap |
| :--- | :--- | :--- | :--- |
| **Serverless Compute** *(Exam Default)* | Lakeguard client isolation; runs as caller or Job/Pipeline `run_as` | **Full native support** | **`[ERROR]`** *(unsupported)* on `sparkContext`/RDDs, init scripts, `CACHE TABLE`. |
| **Standard Access Mode** *(formerly Shared)* | Lakeguard multi-user isolation on Classic VMs | **Full native support** | **`[ERROR]`** *(blocked)* on unallowlisted init scripts/JARs/Maven (`MANAGE ALLOWLIST` required on metastore). |
| **Dedicated Access Mode** *(formerly Single User; user- or group-assigned)* | Single assigned user **or account group** security context (unrestricted RDDs/init scripts) | **DBR 15.4 LTS+** reads (`SELECT`) & **DBR 16.3+** `MERGE`/writes **ONLY if workspace has Serverless enabled** (offloads FGAC filtering via Serverless over ports `8443–8451`) | **`[ERROR]`** on DBR ≤ 15.3, without Serverless, or running utility rewrites (`OPTIMIZE`) on masked tables (`ROW_COLUMN_ACCESS_POLICIES_NOT_SUPPORTED_ON_ASSIGNED_CLUSTERS`). **`[SILENT BUG]`** — Group-assigned Dedicated clusters execute under the **group's** UC grants (not the individual user's!). |

### Minimum Privilege Matrix (Unity Catalog & Workspace ACLs)

| Goal / Scenario | Minimum Required Grants (`Securable → Privileges`) | Example SQL / Action | Outcome Tag, Exam Traps & Caveats |
| :--- | :--- | :--- | :--- |
| **Read a table** | `CATALOG` → `USE CATALOG`<br>`SCHEMA` → `USE SCHEMA`<br>`TABLE` → `SELECT` | `GRANT USE CATALOG ON CATALOG prod TO grp;`<br>`GRANT USE SCHEMA ON SCHEMA prod.silver TO grp;`<br>`GRANT SELECT ON TABLE prod.silver.orders TO grp;` | **`[ERROR]`** — Granting `SELECT` without `USE CATALOG` + `USE SCHEMA` throws an insufficient-privilege error. Granting `SELECT` at the catalog/schema level covers all current & future tables inside. |
| **Insert, update, delete table rows** | `CATALOG` → `USE CATALOG`<br>`SCHEMA` → `USE SCHEMA`<br>`TABLE` → `MODIFY` *(add `SELECT` to read/merge)* | `GRANT SELECT, MODIFY ON TABLE prod.silver.orders TO etl_grp;` | **`[ERROR]`** — `MODIFY` does **not** include `SELECT` (needed for `MERGE` / filtered `UPDATE`), nor does it allow `DROP` or ownership transfer. **Newer (Beta, DBR 18.1+):** fine-grained `INSERT`, `UPDATE`, `DELETE` privileges exist, but `ALTER TABLE`, schema evolution, `OPTIMIZE`, and `VACUUM` still require `MODIFY`. |
| **Query a View (or Dynamic View / Metric View)** | View's `CATALOG` → `USE CATALOG`<br>View's `SCHEMA` → `USE SCHEMA`<br>`VIEW` → `SELECT` | `GRANT SELECT ON VIEW prod.gold.orders_masked TO analysts;` | **`[ERROR]`** *(broken consumer / external query)* — If the view owner loses access to a base table, queries break for everyone; external Iceberg REST engines also fail unless caller holds `SELECT` on all base tables + `EXTERNAL USE SCHEMA`. **`[SILENT BUG]`** *(execution identity)* — Standard views execute base-table reads as the **view owner** (consumers do not need base-table `SELECT`). **Metric View nuance:** Base-table `SELECT` uses the owner's privileges, **while** base-table Row Filters/Masks/ABAC still evaluate against the **querying user's** identity. |
| **Create a Managed Table (or View) vs. External Table** | **Managed / View:** `CATALOG` → `USE CATALOG`; `SCHEMA` → `USE SCHEMA`, `CREATE TABLE` *(+ `SELECT` on base tables when creating a View)*<br>**External Table:** add `EXTERNAL LOCATION` → `CREATE EXTERNAL TABLE` | `GRANT CREATE TABLE ON SCHEMA prod.bronze TO eng_grp;`<br>`GRANT CREATE EXTERNAL TABLE ON EXTERNAL LOCATION raw_s3 TO eng_grp;` | **`[ERROR]`** — `CREATE TABLE` also covers creating **views** and **Streaming Tables**. Creating a **view** also requires **`SELECT` on all underlying tables/views at creation time** (even though consumers won't need it). Always grant `CREATE EXTERNAL TABLE` on the **External Location** (path-scoped), not on the Storage Credential. |
| **Create an External Location** | `METASTORE` → `CREATE EXTERNAL LOCATION`<br>`STORAGE CREDENTIAL` → `CREATE EXTERNAL LOCATION` | `GRANT CREATE EXTERNAL LOCATION ON METASTORE TO infra_grp;`<br>`GRANT CREATE EXTERNAL LOCATION ON STORAGE CREDENTIAL s3_cred TO infra_grp;` | **`[ERROR]`** — **Classic dual-securable trap:** Requires `CREATE EXTERNAL LOCATION` on **both** the metastore **and** the target storage credential (and note you never write a metastore name after `ON METASTORE`). |
| **Create & use Managed / External Volumes** | **Read files:** `USE CATALOG`, `USE SCHEMA`, `READ VOLUME`<br>**Write/delete files:** add `WRITE VOLUME`<br>**Create Managed:** `CREATE VOLUME` on schema<br>**Create External:** add `CREATE EXTERNAL VOLUME` on External Location | `GRANT READ VOLUME, WRITE VOLUME ON VOLUME prod.raw.landing TO etl_grp;`<br>`GRANT CREATE EXTERNAL VOLUME ON EXTERNAL LOCATION raw_s3 TO eng_grp;` | **`[ERROR]`** — Creating, updating, or deleting files in a volume requires **both** `READ VOLUME` and `WRITE VOLUME`. Once an external volume is created, file access is governed by **volume** privileges, not External Location `READ FILES`/`WRITE FILES`. |
| **Discover catalog assets without reading data** | `CATALOG` → `BROWSE` | ``GRANT BROWSE ON CATALOG prod TO `account users`;`` | **`[SUBOPTIMAL: Over-privilege]`** if granting `USE CATALOG` + `SELECT` just for discovery — `BROWSE` exposes object names, schemas, lineage, and owners **without** needing `USE CATALOG` or `USE SCHEMA`, and grants **zero** data read access. |
| **Delegate permission & lifecycle management** | Object (or parent container) → `MANAGE` *(plus `USE CATALOG`/`USE SCHEMA` on parents)* | `GRANT MANAGE ON SCHEMA prod.silver TO domain_stewards;` | **`[ERROR]`** — `MANAGE` allows `GRANT`/`REVOKE`, transferring ownership, renaming, and dropping objects. **Trap:** `ALL PRIVILEGES` does **not** grant `MANAGE`. |
| **Apply Row Filters, Column Masks, or ABAC** | **Manual per-table:** Table owner (or `MANAGE` + `SELECT` on table; + `MODIFY` if altering schema) + `EXECUTE` on SQL UDF<br>**ABAC (recommended):** Catalog/Schema/Metastore admin defines policy over **governed tags** | `ALTER TABLE prod.silver.users SET ROW FILTER prod.sec.region_filter ON (region);`<br>`ALTER TABLE prod.silver.users ALTER COLUMN ssn SET MASK prod.sec.mask_ssn;` | **`[ERROR]`** *(fail-closed)* — At most **1 distinct row filter per `(user, table)`** and **1 distinct mask per `(user, column)`** (overlapping distinct policies fail closed!); cannot be applied to views; dropping the UDF before detaching the filter/mask makes the table **inaccessible**. **`[SUBOPTIMAL: Ops]` / `[SILENT BUG]`** — Manual per-table rules miss future tables and can be altered by table owners, unlike Catalog/Schema **ABAC**. See [[02 - ABAC, PII Masking, Tags & GDPR]]. |
| **Isolate prod data from dev/staging workspaces** | Catalog / External Location / Storage Credential owner or `MANAGE` → set Workspace Binding to `ISOLATED` (`READ_ONLY` or `READ_WRITE`) | `databricks catalogs update prod --isolation-mode ISOLATED`<br>`databricks workspace-bindings update-bindings catalog prod --json '{"add":[{"workspace_id":123,"binding_type":"BINDING_TYPE_READ_ONLY"}]}'` | **`[ERROR]`** — **Overrides SQL grants:** Access from an unbound workspace is denied even for users with explicit `SELECT` / `MODIFY`. `READ_ONLY` blocks all writes from that workspace (great for letting staging read prod safely). Also applies to External Locations and Storage Credentials. |
| **Create & refresh Materialized Views vs. Streaming Tables** | **Create MV:** `USE CATALOG`, `USE SCHEMA`, `CREATE MATERIALIZED VIEW` (target) + `SELECT` on source tables<br>**Create ST:** `CREATE TABLE` (target)<br>**Refresh MV:** `REFRESH` on MV<br>**Refresh standalone ST:** owner or `SELECT` + `MANAGE` | `GRANT CREATE MATERIALIZED VIEW ON SCHEMA prod.gold TO eng_grp;`<br>`GRANT REFRESH ON MATERIALIZED VIEW prod.gold.rev TO ops_grp;` | **`[ERROR]`** — Creating an MV needs `CREATE MATERIALIZED VIEW`, whereas a Streaming Table needs `CREATE TABLE`. **Trap:** You cannot directly transfer ownership of Lakeflow Pipeline MVs/STs with `ALTER TABLE ... OWNER TO` — change the pipeline's **`run_as`** identity instead. |
| **Control who can view, run, edit, or own Lakeflow Jobs & Pipelines** | **Job ACLs:** `CAN VIEW`, `CAN MANAGE RUN` (trigger/cancel), `CAN MANAGE` (edit/schedule/ACLs), `IS OWNER`<br>**Pipeline ACLs:** `CAN VIEW`, `CAN RUN`, `CAN EDIT`, `CAN MANAGE`, `IS OWNER` | Configure in Jobs/Pipelines **Permissions** UI or DABs `permissions:` block; set **`run_as`** to a **Service Principal** | **`[SILENT BUG]`** *(effective identity)* — Clicking "Run Now" executes using the **`Run as`** identity's UC permissions — **not** the user who triggered it; without `RestrictWorkspaceAdmins`, Workspace Admins can reassign `Run as` to any SP/user. **`[ERROR]`** *(ownership limit)* — A job can have only one `IS OWNER` (cannot be a group); changing a **pipeline owner** requires being **both** a Metastore Admin and a Workspace Admin. |

> [!info]- Deep Dive: 4-Stage Unity Catalog Access Evaluation Order (Workspace Binding → Traversal → Grant → Effective Identity)
> 1. **Workspace Binding (`OPEN` default vs. `ISOLATED`):** Checked *before* any SQL grant. If a catalog is bound `ISOLATED` + `BINDING_TYPE_READ_ONLY` to staging, even an owner or admin gets **`[ERROR]`** when attempting a write from staging.
> 2. **Container Traversal (`USE CATALOG` + `USE SCHEMA`):** Required on parent containers for almost every object operation — bypassed **only** by **`BROWSE`** and **`READ METADATA`**.
> 3. **Securable / Inherited Grant:** Checks direct object grants plus privileges inherited from Catalog/Schema (remember metastore grants do **not** inherit down, except `READ METADATA`, and `ALL PRIVILEGES` excludes `MANAGE`, `READ METADATA`, `EXTERNAL USE SCHEMA`, and `EXTERNAL USE LOCATION`).
> 4. **Effective Principal:** Identifies *whose* grants evaluate — caller (plain SQL), **view owner** (standard/dynamic view), **owner for `SELECT` + caller for policies** (Metric View), **`Run as`** identity (Job/Pipeline), or **assigned group** (group-assigned Dedicated cluster).

---

## Tier 2: Should Know

| Goal / Scenario | Minimum Required Grants (`Securable → Privileges`) | Example SQL / Action | Outcome Tag, Exam Traps & Caveats |
| :--- | :--- | :--- | :--- |
| **Create a Delta Share & add tables (Provider)** | `METASTORE` → `CREATE SHARE`<br>Source assets → `USE CATALOG`, `USE SCHEMA`, `SELECT` (or owner) | `GRANT CREATE SHARE ON METASTORE TO share_admins;`<br>`CREATE SHARE partner_share;`<br>`ALTER SHARE partner_share ADD TABLE prod.gold.sales;` | **`[ERROR]`** *(if missing `SELECT`)* — Adding a table/view/volume/notebook to a share requires `SELECT` (or read access) on that asset. See [[04 - Lakeflow Connect, Sharing & Federation]]. |
| **Create a Recipient & grant access to a Share (Provider)** | **Create Recipient:** `METASTORE` → `CREATE RECIPIENT`<br>**Grant Share to Recipient:** Metastore Admin, **OR** (`USE SHARE` + `SET SHARE PERMISSION` or share owner) **AND** (`USE RECIPIENT` or recipient owner) | `GRANT CREATE RECIPIENT ON METASTORE TO share_admins;`<br>`GRANT SELECT ON SHARE partner_share TO RECIPIENT acme_corp;` | **`[ERROR]`** — **`SELECT` is the ONLY privilege** that can be granted on a share to a recipient (`MODIFY` does not exist on shares). |
| **Consume a Delta Share (Recipient)** | `METASTORE` → `USE PROVIDER` (or provider owner) + `CREATE CATALOG` | `GRANT USE PROVIDER, CREATE CATALOG ON METASTORE TO data_leads;`<br>`CREATE CATALOG acme_shared USING SHARE acme_provider.partner_share;` | **`[ERROR]`** *(if missing either metastore grant)* — Once mounted as a catalog, access inside the shared catalog is governed with normal `USE CATALOG`, `USE SCHEMA`, `SELECT` grants (read-only). |
| **Create a Catalog or Schema with custom Managed Storage** | **Catalog:** `METASTORE` → `CREATE CATALOG` + `EXTERNAL LOCATION` → `CREATE MANAGED STORAGE`<br>**Schema:** `CATALOG` → `USE CATALOG`, `CREATE SCHEMA` + `EXTERNAL LOCATION` → `CREATE MANAGED STORAGE` | `GRANT CREATE MANAGED STORAGE ON EXTERNAL LOCATION prod_root TO platform_admins;`<br>`CREATE CATALOG prod MANAGED LOCATION 's3://bucket/prod/';` | **`[ERROR]`** *(if missing `CREATE MANAGED STORAGE`)* — Overrides the metastore root storage so managed tables in that catalog/schema stay isolated in a dedicated bucket/path. |
| **Query System Tables (`system.*`)** | `CATALOG system` → `USE CATALOG`<br>`SCHEMA system.billing` → `USE SCHEMA`<br>`SCHEMA` (or table) → `SELECT` | `GRANT USE CATALOG ON CATALOG system TO finops_grp;`<br>`GRANT USE SCHEMA, SELECT ON SCHEMA system.billing TO finops_grp;` | **`[ERROR]`** — Restricted to Account Admins by default; an Account + Metastore Admin must enable schemas and grant access. **Shortcut:** `system.<schema>_by_principal` views are queryable by all account users by default and auto-filter rows to objects the caller can access. See [[01 - System Tables]]. |
| **Create & run Unity Catalog UDFs or Registered Models** | **Create:** `USE CATALOG`, `USE SCHEMA`, `CREATE FUNCTION` (or `CREATE MODEL` / `CREATE MODEL VERSION`)<br>**Invoke:** `USE CATALOG`, `USE SCHEMA`, `EXECUTE` | `GRANT CREATE FUNCTION ON SCHEMA prod.shared TO eng_grp;`<br>`GRANT EXECUTE ON FUNCTION prod.shared.clean_region TO analysts;` | **`[ERROR]`** *(if missing `EXECUTE`)* — `EXECUTE` lets users invoke a UDF or load a registered model for inference and view its definition/metadata. |
| **Lakehouse Federation (External DBs)** | **Create Connection:** `METASTORE` → `CREATE CONNECTION`<br>**Create Foreign Catalog:** `METASTORE` → `CREATE CATALOG` + `CONNECTION` → `CREATE FOREIGN CATALOG` *(+ `CREATE FOREIGN SECURABLE` on External Location if cloud path needed)* | `GRANT CREATE CONNECTION ON METASTORE TO fed_admins;`<br>`GRANT CREATE FOREIGN CATALOG ON CONNECTION pg_conn TO fed_admins;` | **`[ERROR]`** *(if missing either grant)* — To query tables inside the foreign catalog, regular users only need standard `USE CATALOG`, `USE SCHEMA`, `SELECT` on the foreign catalog (never source DB credentials). See [[04 - Lakeflow Connect, Sharing & Federation]]. |
| **Apply standard tags vs. Governed Tags** | **Standard tag:** Object (or parent) → `APPLY TAG`<br>**Governed tag:** `APPLY TAG` on object **AND** `ASSIGN` on the governed tag | `GRANT APPLY TAG ON CATALOG prod TO stewards;`<br>`ALTER TABLE prod.silver.users SET TAGS ('pii' = 'true');` | **`[ERROR]`** — `APPLY TAG` on a table or view also allows column-level tagging; on a registered model it allows version tagging. Governed tags additionally require `ASSIGN` so unapproved users can't bypass ABAC policies. |

> [!info]- Deep Dive: The 6 Dual-Securable Grants Every DE Pro Candidate Must Memorize
> 1. **Create External Location:** `CREATE EXTERNAL LOCATION` on **`METASTORE`** + on **`STORAGE CREDENTIAL`**.
> 2. **Create External Table / Volume:** `CREATE TABLE` / `CREATE VOLUME` on **`SCHEMA`** + `CREATE EXTERNAL TABLE` / `CREATE EXTERNAL VOLUME` on **`EXTERNAL LOCATION`**.
> 3. **Custom Managed Storage:** `CREATE CATALOG` / `CREATE SCHEMA` on **`METASTORE`**/**`CATALOG`** + `CREATE MANAGED STORAGE` on **`EXTERNAL LOCATION`**.
> 4. **Create Foreign Catalog:** `CREATE CATALOG` on **`METASTORE`** + `CREATE FOREIGN CATALOG` on **`CONNECTION`**.
> 5. **Apply Governed Tag:** `APPLY TAG` on **target object** + `ASSIGN` on the **governed tag**.
> 6. **Grant Share to Recipient:** `USE SHARE` + `SET SHARE PERMISSION` (on **Share**) + `USE RECIPIENT` (on **Recipient**).

---

> [!note]- Tier 3: Curveballs & Niche Access Controls
> | Goal / Scenario | Minimum Required Grants (`Securable → Privileges`) | Example SQL / Action | Exam Traps & Caveats |
> | :--- | :--- | :--- | :--- |
> | **Read UC tables or views from an External Engine (Iceberg REST / open APIs)** | **Table:** `USE CATALOG`, `USE SCHEMA`, `SELECT` + `SCHEMA` → `EXTERNAL USE SCHEMA` *(or `EXTERNAL LOCATION` → `EXTERNAL USE LOCATION`)*<br>**View:** `SELECT` on view **AND every underlying table/view** + `EXTERNAL USE SCHEMA` | `GRANT EXTERNAL USE SCHEMA ON SCHEMA prod.gold TO ext_reader;` | **`[ERROR]`** *(two traps)* — (1) `ALL PRIVILEGES` does **not** include `EXTERNAL USE SCHEMA` or `EXTERNAL USE LOCATION`. (2) Unlike Databricks compute, external engines do **not** run views with the view owner's privileges — caller must hold `SELECT` on all base tables too. |
> | **Audit permissions & policies without modifying or reading data** | Object (or `METASTORE` / `CATALOG` / `SCHEMA`) → `READ METADATA` | `GRANT READ METADATA ON CATALOG prod TO sec_auditors;` | **`[ERROR]`** *(if omitted — excluded from `ALL PRIVILEGES`)* — Child of `MANAGE`; lets auditors see grants, filters, masks, and ABAC policies (`SHOW POLICIES`) **without** requiring `USE CATALOG`/`USE SCHEMA`. **Unique rule:** `READ METADATA` is the **only** metastore-level privilege that inherits down to all objects. |
> | **Allow init scripts / JARs / Maven libs on Standard UC clusters** | `METASTORE` → `MANAGE ALLOWLIST` | `GRANT MANAGE ALLOWLIST ON METASTORE TO platform_admins;` | **`[ERROR]`** *(blocked lib/init script)* — Standard (shared) UC compute blocks arbitrary init scripts and JARs unless allowlisted on the metastore. |
> | **Access external cloud services via Service Credentials** | **Create:** `METASTORE` → `CREATE SERVICE CREDENTIAL`<br>**Use in code:** `SERVICE CREDENTIAL` → `ACCESS` | `GRANT ACCESS ON SERVICE CREDENTIAL sqs_cred TO etl_grp;` | **`[ERROR]`** *(access denied)* — Distinct from Storage Credentials (cloud object storage paths); Service Credentials govern non-storage cloud SDK calls (SQS, Kinesis, Pub/Sub, Bedrock, Key Vault). |
> | **Databricks Clean Rooms** | `METASTORE` → `CREATE CLEAN ROOM`<br>`CLEAN ROOM` → `MODIFY CLEAN ROOM` / `EXECUTE CLEAN ROOM TASK` | `GRANT CREATE CLEAN ROOM ON METASTORE TO collab_leads;` | **`[ERROR]`** *(if missing)* — Multi-party collaboration without exposing raw underlying data; note `USE MARKETPLACE ASSETS` on metastore is the counterpart for installing Databricks Marketplace listings. |
> | **Workspace Secret Scopes & Restricting Workspace Admins** | **Secret Scopes (CLI/API):** `READ`, `WRITE`, `MANAGE` ACLs<br>**Admin hardening:** Enable `RestrictWorkspaceAdmins` (Account Admin) | `databricks secrets put-acl prod-scope etl-sp READ` | **`[SUBOPTIMAL: Security]`** *(default disabled)* — By default, Workspace Admins can change any job's `Run as` identity to any user or Service Principal; enabling **`RestrictWorkspaceAdmins`** blocks privilege escalation via jobs. *(Note: UC-governed `SECRET` objects also exist with `READ SECRET` / `WRITE SECRET`.)* |

---

> [!example]- Core UC Grants, Workspace Isolation & Ownership Recipes
> ```sql
> -- 1. Least-privilege traversal + read (always use ACCOUNT groups in UC, never workspace-local groups!)
> GRANT USE CATALOG ON CATALOG prod TO `analysts_acct`;
> GRANT USE SCHEMA ON SCHEMA prod.silver TO `analysts_acct`;
> GRANT SELECT ON TABLE prod.silver.orders TO `analysts_acct`;
>
> -- 2. ALL PRIVILEGES excludes MANAGE, READ METADATA, EXTERNAL USE SCHEMA, EXTERNAL USE LOCATION
> GRANT READ METADATA ON CATALOG prod TO `sec_auditors`;    -- NO USE CATALOG/SCHEMA needed! ONLY metastore privilege that inherits down!
> GRANT EXTERNAL USE SCHEMA ON SCHEMA prod.gold TO `ext_readers`;
>
> -- 3. Ownership best practice (assign to account group; Pipeline MVs/STs use run_as instead of ALTER TABLE OWNER!)
> ALTER TABLE prod.silver.orders OWNER TO `data_eng_acct`;
> ```
>
> ```bash
> # 4. Isolate catalog from dev/staging workspaces (overrides SQL GRANTs!)
> # isolation-mode options: OPEN (default) | ISOLATED
> databricks catalogs update prod --isolation-mode ISOLATED
>
> # binding_type options: BINDING_TYPE_READ_WRITE (default) | BINDING_TYPE_READ_ONLY
> databricks workspace-bindings update-bindings catalog prod --json '{
>   "add": [{ "workspace_id": 123456789, "binding_type": "BINDING_TYPE_READ_ONLY" }]
> }'
> ```

> [!question]- Spot the Bug / Quick Self-Check
> 1. An admin runs `GRANT SELECT ON TABLE prod.silver.orders TO analysts;`, yet analysts still get an insufficient-privilege error querying the table. Why?
> 2. A steward is granted `ALL PRIVILEGES ON SCHEMA prod.silver`, yet cannot grant access to others, audit policies via `READ METADATA`, or allow external engines to read tables. Why?
> 3. Analysts query `prod.gold.orders_view` successfully on Databricks SQL, even though they lack `SELECT` on the base table — yet an external Iceberg REST client fails reading the same view. Why?
> 4. An engineer drops a column-masking UDF `prod.sec.mask_ssn` *before* detaching the mask from `prod.silver.users`. What happens?
> 5. A user with `CAN MANAGE RUN` clicks "Run Now" on a Lakeflow Job, assuming their personal UC permissions will be used. Which identity actually runs the job?
>
> > [!success]- Reveal Fixes
> > 1. **`[ERROR]`** — Traversal requires **`USE CATALOG`** on `prod` and **`USE SCHEMA`** on `prod.silver` in addition to `SELECT` on the table.
> > 2. **`[ERROR]`** — `ALL PRIVILEGES` **never** includes **`MANAGE`**, **`READ METADATA`**, **`EXTERNAL USE SCHEMA`**, or **`EXTERNAL USE LOCATION`**.
> > 3. **`[ERROR]`** — On Databricks compute, views execute with the **view owner's** privileges. External engines do **not** — the caller must hold `SELECT` on every underlying table/view plus `EXTERNAL USE SCHEMA` (or `EXTERNAL USE LOCATION`).
> > 4. **`[ERROR]`** — Dropping the UDF before dropping the filter/mask renders the table **inaccessible**.
> > 5. **`[SILENT BUG]`** — The job executes using its **`Run as`** identity (ideally a Service Principal) — **not** the user who clicked "Run Now".

## Sources

1. [Privileges for Unity Catalog volumes](https://docs.databricks.com/aws/en/volumes/privileges)
2. [Unity Catalog privileges reference](https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/privileges-reference)
3. [Manage identities, permissions, and privileges for Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/privileges)
