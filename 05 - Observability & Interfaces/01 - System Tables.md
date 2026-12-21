---
exam_sections: [4, 5, 6, 8]
priority: 1
status: complete
tags: [databricks, de-pro, system-tables, monitoring, billing, audit]
---

# System Tables

## Universal Rules (Memorize First)

1. **Permissions (`system.*` vs. `system.*_by_principal`):** System tables require Unity Catalog and are restricted to Account Admins by default; an Account + Metastore Admin must grant `USE CATALOG`, `USE SCHEMA`, and `SELECT`. Many schemas also provide **system views** under `system.<schema>_by_principal.*` (e.g., `system.lakeflow_by_principal.jobs`), which every account user can query by default and which automatically filter rows to objects the caller can view (requires DBR 19+ / ABAC-capable compute).
2. **Regional vs. Global scope:** Operational tables (`access`, `compute`, `lakeflow`, `query`, `storage`) are **Regional** — they contain all workspaces in the *same cloud region*, so to inspect another region you must query from a workspace in that region. Billing (`system.billing.*`) is **Global** across your entire account.
3. **Retention:** Standard free retention is **395 days** for most operational tables (Account Admins can configure supported tables between 30 and 3,650 days).
4. **`system.information_schema` is different:** It exposes *live* Unity Catalog metadata (tables, columns, grants, shares) rather than historical append-only operational logs.

---

## Tier 1: Must Know

| System Table | What It Tracks | Key Columns & Join Pattern | Outcome Tag, Exam Caveats & Traps |
| :--- | :--- | :--- | :--- |
| **`system.billing.usage`**<br>*(Global · Hourly)* | All billable DBU usage across workspaces, SKUs, jobs, pipelines, warehouses, and serverless compute. | `usage_quantity`, `sku_name`, `usage_metadata.job_id`, `custom_tags`, `billing_origin_product`, `usage_date` | **`[SILENT BUG]`** *(incomplete spend)* — Only records **DBUs**, not dollars (join with `list_prices` or `account_prices`). Serverless & new workspace records can lag (typically up to ~12 hours). Shared job clusters attribute DBUs at cluster/job level rather than per-task, and untagged Serverless spend aggregates untagged unless `budget_policy_id` / custom tags are set. **`[ERROR]`** *(access)* — Requires Account/Metastore Admin enablement + `USE CATALOG`/`USE SCHEMA`/`SELECT`. |
| **`system.billing.list_prices`**<br>*(Global · SCD Type 2)* | Historical and current **public list prices** (USD) per `sku_name` and `cloud`. | `pricing.default`, `cloud`, `sku_name`, `usage_start_time >= price_start_time AND (usage_start_time < price_end_time OR price_end_time IS NULL)` | **`[SILENT BUG]`** *(cost inflation)* — **SCD Type 2 trap:** Joining only on `sku_name` without matching `cloud` + `usage_start_time` inside `[price_start_time, price_end_time)` causes duplicate-row cost inflation. Reflects public list prices only — not custom contract discounts. |
| **`system.access.audit`**<br>*(Regional)* | Account- and workspace-level security & governance audit logs. | `service_name = 'unityCatalog'`, `action_name`, `user_identity.email`, `request_params.full_name_arg`, `response`, `event_date` | **`[SILENT BUG]`** *(regional blind spot)* — Audit logs from workspaces in another cloud region will not appear here. **`[ERROR]`** *(access)* — Requires UC enablement + `USE CATALOG`/`USE SCHEMA`/`SELECT`. Go-to table for `GRANT`/`REVOKE`, denials, and table deletions. |
| **`system.access.table_lineage`** &<br>**`system.access.column_lineage`**<br>*(Regional · 395d)* | Read/write data lineage down to table and column level across jobs, notebooks, pipelines, and dashboards. | `source_table_full_name`, `target_table_full_name`, `entity_type`, `entity_id`, `event_date` | **`[SILENT BUG]`** *(missing edges)* — `column_lineage` omits write events that have **no upstream source** (e.g., hardcoded inserts). Join `entity_id` (where `entity_type = 'PIPELINE'` or `'JOB'`) to attribute downstream table costs or impact analysis. |
| **`system.query.history`**<br>*(Regional · 395d)* | Statement-level query performance, caching, spill, and caller metadata. | `statement_id`, `executed_by`, `execution_status`, `total_duration_ms`, `read_io_cache_percent`, `cache_origin_statement_id`, `query_source` | **`[SILENT BUG]`** *(masked/partial metrics)* — `statement_text` is **masked by default** unless caller is Account Admin or in `databricks_pii_access`; `total_duration_ms` excludes result fetch time; `cache_origin_statement_id != statement_id` flags Query Result Cache hits. **`[ERROR]`** *(compute)* — Dedicated compute < DBR 15.4 or without Serverless enabled cannot query it. |
| **`system.lakeflow.jobs`**, **`job_tasks`**,<br>**`job_run_timeline`**, **`job_task_run_timeline`**<br>*(Regional · 395d · `jobs`/`job_tasks` SCD2)* | Full history of job/task configs plus run/task start, end, result state, and durations (replaces legacy `system.workflow.*`). | `(workspace_id, job_id)`, `job_run_id`, `run_id`, `task_key`, `result_state`, `period_start_time`, `period_end_time` | **`[ERROR]`** *(missing column)* — **`job_task_run_timeline` has NO `execution_duration_seconds` column** (derive duration from `period_start_time`/`period_end_time`). **`[SILENT BUG]`** *(0 duration / split runs)* — Legacy `job_run_timeline` duration columns log **`0`** for modern/multi-task jobs. Long runs are **sliced into hourly rows** where intermediate slices have **`result_state IS NULL`** — group per `(workspace_id, job_id, job_run_id, run_id, task_key)` and take **`MAX(result_state)`**! Join `billing.usage` to `lakeflow.jobs` on **composite `(workspace_id, job_id)`** after SCD2 dedup (`QUALIFY ROW_NUMBER() ... ORDER BY change_time DESC = 1`). |
| **`system.lakeflow.pipelines`** &<br>**`pipeline_update_timeline`**<br>*(Regional · `pipelines` Indefinite, timeline 395d)* | Metadata for all Lakeflow Declarative Pipelines (including SQL-created STs/MVs) and their update execution timelines. | `workspace_id`, `pipeline_id`, `update_id`, `result_state`, `MIN(period_start_time)`, `MAX(period_end_time)` | **`[SILENT BUG]`** *(inflated counts)* — Updates are sliced into hourly time periods — aggregate by `(workspace_id, pipeline_id, update_id)` to find true start/end times and use `MAX(result_state)`. Combine with `system.lakeflow.pipeline_events` for flow-level diagnostics. |
| **`system.storage.predictive_optimization_operations_history`**<br>*(Regional)* | History, metrics, status, and cost of Predictive Optimization runs (`COMPACTION`, `VACUUM`, `ANALYZE`, `CLUSTERING`, `AUTO_CLUSTERING_COLUMN_SELECTION`). | `catalog_name`, `schema_name`, `table_name`, `operation_type`, `usage_unit = 'ESTIMATED_DBU'`, `operation_metrics['amount_of_data_compacted_bytes']` | **`[SILENT BUG]`** *(approximated per-table cost)* — Multiple operations can share a cluster, so per-operation DBUs are approximated (`ESTIMATED_DBU`), though cluster totals are exact. UC **managed** tables only. |

> [!info]- Deep Dive: The 3 System-Table Join Patterns That Prevent Silent Number Inflation
> 1. **Point-in-Time SCD2 Join (`billing.usage` → `list_prices`):** Prices change over time. Match `u.cloud = lp.cloud AND u.sku_name = lp.sku_name AND u.usage_start_time >= lp.price_start_time AND (u.usage_start_time < lp.price_end_time OR lp.price_end_time IS NULL)` — omitting the time bound multiplies spend across every historical price row.
> 2. **Latest-Config SCD2 Dedup (`lakeflow.jobs`, `compute.clusters`, `compute.warehouses`):** Always deduplicate to the latest `change_time` via `QUALIFY ROW_NUMBER() OVER (PARTITION BY workspace_id, job_id ORDER BY change_time DESC) = 1` before joining. Always include **`workspace_id`** in job joins because `job_id` is only unique *within* one workspace!
> 3. **Hourly Timeline Slice Rollup (`job_task_run_timeline`, `pipeline_update_timeline`):** Long runs emit one row per hour with `result_state IS NULL` on intermediate slices. Roll up by `(workspace_id, job_id, job_run_id, run_id, task_key)` using `SUM(TIMESTAMPDIFF(SECOND, period_start_time, period_end_time))` and **`MAX(result_state)`** — never `COUNT(*)` or `GROUP BY result_state`.

---

## Tier 2: Should Know

| System Table | What It Tracks | Key Columns & Join Pattern | Outcome Tag, Exam Caveats & Traps |
| :--- | :--- | :--- | :--- |
| **`system.compute.clusters`**<br>*(Regional · SCD Type 2)* | Full configuration history of every classic cluster (worker counts, autoscaling, node types, Photon, custom tags). | `(workspace_id, cluster_id)`, `cluster_name`, `driver_node_type`, `worker_node_type`, `QUALIFY ROW_NUMBER() OVER (PARTITION BY workspace_id, cluster_id ORDER BY change_time DESC) = 1` | **`[SILENT BUG]`** — **SCD Type 2:** Always deduplicate by `(workspace_id, cluster_id)` to the latest `change_time` before joining to `billing.usage` or `node_timeline`, or you will multiply rows. Classic clusters only — serverless workloads don't create rows here. |
| **`system.compute.node_timeline`**<br>*(Regional)* | Minute-by-minute hardware telemetry per node: CPU, memory, swap, network bytes. | `cluster_id`, `driver = true`, `AVG(cpu_user_percent)`, `MAX(mem_used_percent)`, `mem_swap_percent`, `end_time` | **`[SILENT BUG]`** *(empty on Serverless)* — Classic clusters only (Serverless logs no node rows here). Primary table for spotting **over-provisioned clusters** (low CPU/memory) or **driver bottlenecks** (`driver = true` vs. workers). |
| **`system.compute.warehouses`** &<br>**`system.compute.warehouse_events`**<br>*(Regional)* | SQL Warehouse configuration history (`warehouses`, SCD2) and lifecycle/scaling events (`start`, `stop`, cluster scaling). | `warehouse_id`, `event_type`, `cluster_count`, `event_time` | **`[SILENT BUG]`** *(SCD2 join multiplication)* — Deduplicate `warehouses` by latest `change_time`. Use alongside `system.query.history` to diagnose queueing, cold-start latency, or aggressive auto-stop causing frequent restarts. |
| **`system.lakeflow.pipeline_events`**<br>*(Regional · 395d · Append-only)* | Account/region-wide Lakeflow Declarative Pipelines event log — flow progress, DQ expectations, lifecycle events, errors. | `pipeline_id`, `origin.flow_name`, `event_type`, `level`, `message`, `event_time` | **`[SILENT BUG]`** *(sentinel skew)* — GA as `system.lakeflow.pipeline_events`. **Retains history even after a pipeline is deleted**. Exclude `flow_name = 'pipelines.flowTimeMetrics.missingFlowName'` when grouping metrics by flow. See [[02 - Lakehouse Alerts & Event Logs]]. |
| **`system.billing.account_prices`**<br>*(Global · Opt-in Preview)* | Account-specific **contracted/discounted** SKU prices (used in Usage Dashboard v2.0 alongside `system.billing_by_principal` views). | `sku_name`, `pricing.effective_list.default`, `price_end_time IS NULL` | **`[SILENT BUG]`** *(contract vs. public rate)* — Opt-in enterprise Preview table reflecting negotiated pricing (unlike `list_prices`, which holds public catalog rates). |
| **`system.information_schema.*`**<br>*(Metastore · Live Metadata)* | Live Unity Catalog metadata across all catalogs: `tables`, `columns`, `table_privileges`, `schemata`, `table_share_usage`, `volumes`. | `table_catalog`, `table_schema`, `table_name`, `table_type` | **`[SILENT BUG]`** *(no history)* — **Not an admin-only log:** Automatically scoped to objects the querying user has `BROWSE` / `USE` privileges on, and reflects **current state only** (no historical audit trail). |
| **`system.data_quality_monitoring.table_results`**<br>*(Regional)* | Output of automated Data Quality Monitoring (freshness/completeness anomaly detection and profiling) across UC tables. | `event_time`, table/check outcome columns | **`[SUBOPTIMAL: Polling]`** if querying per-table monitor outputs — centralizes automated quality check outcomes across schemas for Databricks SQL Alerts. |

> [!info]- Deep Dive: Global vs. Regional Scope & `system.<schema>_by_principal` Row-Filtered Views
> - **Global vs. Regional Scope:** Only `system.billing.*` and `system.access.workspaces_latest` are **Global** (account-wide across every cloud region). Operational logs (`access.audit`, `access.*_lineage`, `compute.*`, `lakeflow.*`, `query.history`, `storage.*`) are **Regional** — querying `system.access.audit` from a US-East workspace silently omits EU-West events with zero error.
> - **Self-Service `_by_principal` Views:** Schemas like `system.lakeflow_by_principal.*` and `system.billing_by_principal.*` mirror the exact columns of their base tables but dynamically filter rows to objects the caller can view — letting engineers monitor their own jobs/pipelines/spend without granting full account-wide `system.*` access.

---

> [!note]- Tier 3: Curveballs & Niche System Tables
> | System Table | What It Tracks | Key Columns & Join Pattern | Exam Caveats & Traps |
> | :--- | :--- | :--- | :--- |
> | **`system.access.workspaces_latest`**<br>*(Global)* | Latest metadata mapping `workspace_id` to human-readable workspace names, URLs, and statuses. | `workspace_id`, `workspace_name` (join with `billing.usage`, `lakeflow.*`, `audit`) | **`[SILENT BUG]`** *(raw IDs only without join)* — Essential lookup join because operational/billing tables store numeric `workspace_id` rather than names. |
> | **`system.access.inbound_network`** &<br>**`system.access.outbound_network`**<br>*(Regional)* | Network access logs — blocked/allowed inbound requests (IP access lists) and Serverless outbound egress control events. | `event_time`, `access_type = 'DENY'`, `destination` | **`[ERROR]`** *(blocked egress diagnostic)* — Key troubleshooting table when a Serverless job or notebook fails to reach an external API/storage endpoint due to **Serverless Egress Control**. |
> | **`system.access.clean_room_events`**<br>*(Regional · Preview)* | Databricks Clean Rooms actions: creation, asset updates/reviews, notebook/JAR run starts & completions. | `clean_room_name`, `event_type`, `initiator_collaborator_alias`, `central_clean_room_id` | **`[SILENT BUG]`** *(unattributed cost)* — Join to `system.billing.usage` via `usage_metadata.central_clean_room_id` to attribute Clean Room compute costs. |
> | **`system.marketplace.listing_access_events`** &<br>**`listing_funnel_events`**<br>*(Regional · 395d)* | Provider-side Databricks Marketplace analytics: consumer requests/downloads and listing views/clicks. | `listing_name`, `event_type` | **`[SILENT BUG]`** *(missing recent events)* — Auto-enabled on listing creation; records typically arrive within ~1 hour. |
> | **`system.compute.node_types`** &<br>**`system.compute.instance_events`**<br>*(Regional · 395d)* | Cloud instance hardware specs (vCPU, memory, GPU per `node_type`) and instance lifecycle/spot-interruption events. | `node_type`, `core_count`, `memory_mb`, `gpu_count` | **`[SILENT BUG]`** *(missing spot context)* — Join `node_types` with `clusters` or `node_timeline` for core-hours / memory-GB-hours; check `instance_events` for spot preemptions. |
> | **`system.billing.cost`**<br>*(Global · Beta)* | Pre-computed USD spend (including add-ons & standard pricing tiers) without manual `list_prices` multiplication. | Join to `system.billing.usage` on `related_usage_record_id = record_id` | **`[SILENT BUG]`** *(Beta / preview availability)* — Verify enablement in account; for GA public-rate attribution use `usage` + `list_prices`. |
> | **`system.serving.served_entities`**<br>*(Regional)* | Model Serving endpoint/entity configurations and lifecycle history. | `endpoint_name`, `entity_name`, `created_by`, `delete_time IS NULL` | **`[SILENT BUG]`** *(deleted entities included without `delete_time IS NULL`)* — Joined with `system.billing.usage` for AI/Model Serving cost attribution. |

---

> [!example]- Tier 1 SQL Recipes (Core Exam Tables 1–8)
> ```sql
> -- 1. system.billing.usage (Global | Hourly; default retention: 395d, configurable 30–3650d)
> -- Tracks DBUs only (not USD); join with list_prices or account_prices for cost.
> SELECT
>   usage_metadata.job_id,
>   SUM(usage_quantity) AS dbus
> FROM system.billing.usage
> WHERE usage_date >= current_date() - 30
>   AND billing_origin_product = 'JOBS'                -- options e.g.: JOBS | DLT | SQL | MODEL_SERVING | INTERACTIVE | PREDICTIVE_OPTIMIZATION (NEVER 'ALL_PURPOSE' — that lives in sku_name!)
> GROUP BY 1
> ORDER BY 2 DESC;
>
> -- 2. system.billing.list_prices (Global | SCD Type 2)
> -- TRAP: Always match usage_start_time against price_start_time / price_end_time
> -- (or price_end_time IS NULL) to avoid duplicate-row cost inflation.
> SELECT
>   u.sku_name,
>   ROUND(SUM(u.usage_quantity * lp.pricing.default), 2) AS est_usd
> FROM system.billing.usage u
> JOIN system.billing.list_prices lp
>   ON u.cloud = lp.cloud
>  AND u.sku_name = lp.sku_name
>  AND u.usage_start_time >= lp.price_start_time
>  AND (u.usage_start_time < lp.price_end_time OR lp.price_end_time IS NULL)
> GROUP BY 1;
>
> -- 3. system.access.audit (Regional)
> -- Security & governance audit log (GRANT/REVOKE, table deletes, access checks).
> SELECT
>   event_time,
>   user_identity.email,
>   action_name,
>   request_params.full_name_arg
> FROM system.access.audit
> WHERE service_name = 'unityCatalog'
>   AND action_name IN ('deleteTable', 'updatePermissions')
>   AND event_date >= current_date() - 7;
>
> -- 4. system.access.table_lineage / column_lineage (Regional | 395d)
> -- Note: column_lineage omits write events with no upstream source.
> SELECT DISTINCT
>   target_table_full_name,
>   entity_type
> FROM system.access.table_lineage
> WHERE source_table_full_name = 'prod.silver.orders'
>   AND event_date >= current_date() - 30;
>
> -- 5. system.query.history (Regional | 395d)
> -- TRAP: statement_text is masked unless caller is Account Admin or in databricks_pii_access.
> -- cache_origin_statement_id != statement_id indicates a result-cache hit.
> SELECT
>   statement_id,
>   executed_by,
>   total_duration_ms,
>   read_io_cache_percent
> FROM system.query.history
> WHERE execution_status = 'FINISHED'                  -- options: FINISHED | FAILED | CANCELED
>   AND start_time >= current_timestamp() - INTERVAL 1 DAY
> ORDER BY total_duration_ms DESC
> LIMIT 20;
>
> -- 6. system.lakeflow.job_task_run_timeline + composite SCD2 join to lakeflow.jobs (Regional | 395d)
> -- TRAP 1: job_task_run_timeline has NO execution_duration_seconds column (derive from period_start_time / period_end_time)!
> -- TRAP 2: job_run_timeline duration cols log 0 for modern multi-task jobs.
> -- TRAP 3: Long runs are sliced into hourly rows with result_state IS NULL on intermediate slices -> use MAX(result_state)!
> WITH latest_jobs AS (
>   SELECT workspace_id, job_id, name
>   FROM system.lakeflow.jobs
>   QUALIFY ROW_NUMBER() OVER (PARTITION BY workspace_id, job_id ORDER BY change_time DESC) = 1
> )
> SELECT
>   t.workspace_id,
>   t.job_id,
>   j.name AS job_name,
>   t.job_run_id,
>   t.run_id,
>   t.task_key,
>   MAX(t.result_state) AS final_result_state,
>   SUM(TIMESTAMPDIFF(SECOND, t.period_start_time, t.period_end_time)) AS slice_duration_sec
> FROM system.lakeflow.job_task_run_timeline t
> LEFT JOIN latest_jobs j
>   ON t.workspace_id = j.workspace_id AND t.job_id = j.job_id
> WHERE t.period_end_time >= current_timestamp() - INTERVAL 7 DAYS
> GROUP BY t.workspace_id, t.job_id, j.name, t.job_run_id, t.run_id, t.task_key;
>
> -- 7. system.lakeflow.pipeline_update_timeline (Regional | 395d)
> -- TRAP: Long updates are sliced into hourly rows where intermediate slices have result_state IS NULL.
> -- Aggregate by (workspace_id, pipeline_id, update_id) and take MAX(result_state) — NEVER GROUP BY result_state!
> SELECT
>   workspace_id,
>   pipeline_id,
>   update_id,
>   MAX(result_state) AS final_result_state,
>   MIN(period_start_time) AS started_at,
>   MAX(period_end_time) AS ended_at
> FROM system.lakeflow.pipeline_update_timeline
> GROUP BY workspace_id, pipeline_id, update_id;
>
> -- 8. system.storage.predictive_optimization_operations_history (Regional)
> -- Per-operation DBUs are ESTIMATED_DBU when multiple ops share a cluster.
> SELECT
>   catalog_name,
>   schema_name,
>   table_name,
>   operation_type,
>   SUM(usage_quantity) AS est_dbus
> FROM system.storage.predictive_optimization_operations_history
> WHERE usage_unit = 'ESTIMATED_DBU'
>   AND start_time >= current_timestamp() - INTERVAL 30 DAYS
> GROUP BY ALL
> ORDER BY est_dbus DESC;
> ```

> [!example]- Tier 2 SQL Recipes (Cost, Performance & Monitoring 9–15)
> ```sql
> -- 9. system.compute.clusters (Regional | SCD Type 2)
> -- TRAP: Deduplicate to latest change_time before joining to billing/node_timeline.
> -- Classic clusters only (serverless does not create rows here).
> SELECT
>   workspace_id,
>   cluster_id,
>   cluster_name,
>   driver_node_type,
>   worker_node_type
> FROM system.compute.clusters
> QUALIFY ROW_NUMBER() OVER (
>   PARTITION BY workspace_id, cluster_id
>   ORDER BY change_time DESC
> ) = 1;
>
> -- 10. system.compute.node_timeline (Regional)
> -- Spot over-provisioned clusters or driver bottlenecks (filter driver = true).
> SELECT
>   cluster_id,
>   AVG(cpu_user_percent) AS avg_cpu,
>   MAX(mem_used_percent) AS peak_mem
> FROM system.compute.node_timeline
> WHERE end_time >= current_timestamp() - INTERVAL 7 DAYS
> GROUP BY cluster_id
> HAVING avg_cpu <= 20;
>
> -- 11. system.compute.warehouse_events (Regional)
> -- Pair with system.query.history to diagnose cold starts, scaling, and queueing.
> SELECT
>   warehouse_id,
>   event_type,
>   cluster_count,
>   event_time
> FROM system.compute.warehouse_events
> WHERE event_time >= current_timestamp() - INTERVAL 7 DAYS
> ORDER BY event_time DESC;
>
> -- 12. system.lakeflow.pipeline_events (Regional | 395d | Append-only)
> -- Retains history even after a pipeline is deleted.
> SELECT
>   pipeline_id,
>   origin.flow_name,
>   event_type,
>   level,
>   message
> FROM system.lakeflow.pipeline_events
> WHERE level = 'ERROR'
>   AND event_time >= current_timestamp() - INTERVAL 1 DAY;
>
> -- 13. system.billing.account_prices (Global)
> -- Negotiated/contracted account prices (vs. public catalog rates in list_prices).
> SELECT
>   sku_name,
>   pricing.effective_list.default AS contract_price
> FROM system.billing.account_prices
> WHERE price_end_time IS NULL;
>
> -- 14. system.information_schema.tables (Metastore | Live Metadata)
> -- Live current state only; auto-scoped to caller's BROWSE/USE privileges.
> SELECT
>   table_catalog,
>   table_schema,
>   table_name,
>   table_type
> FROM system.information_schema.tables
> WHERE table_type IN ('MANAGED', 'EXTERNAL', 'STREAMING_TABLE', 'MATERIALIZED_VIEW');
>
> -- 15. system.data_quality_monitoring.table_results (Regional)
> -- Centralized anomaly detection & profiling outcomes for SQL Alerts.
> SELECT *
> FROM system.data_quality_monitoring.table_results
> ORDER BY event_time DESC
> LIMIT 50;
> ```

> [!example]- Tier 3 SQL Recipes (Governance, Networking & Infra 16–21)
> ```sql
> -- 16. system.access.workspaces_latest (Global)
> -- Maps numeric workspace_id to human-readable workspace names.
> SELECT
>   w.workspace_name,
>   SUM(u.usage_quantity) AS dbus
> FROM system.billing.usage u
> JOIN system.access.workspaces_latest w
>   ON u.workspace_id = w.workspace_id
> GROUP BY 1;
>
> -- 17. system.access.outbound_network (Regional)
> -- Diagnose Serverless Egress Control blocks.
> SELECT
>   event_time,
>   access_type,
>   destination
> FROM system.access.outbound_network
> WHERE access_type = 'DENY'
>   AND event_time >= current_timestamp() - INTERVAL 1 DAY;
>
> -- 18. system.access.clean_room_events (Regional)
> -- Join to billing.usage via usage_metadata.central_clean_room_id for cost attribution.
> SELECT
>   clean_room_name,
>   event_type,
>   initiator_collaborator_alias,
>   event_time
> FROM system.access.clean_room_events
> WHERE event_type = 'RUN_NOTEBOOK_COMPLETED';
>
> -- 19. system.marketplace.listing_funnel_events (Regional | 395d)
> -- Provider-side Databricks Marketplace views/clicks (auto-enabled on listing creation).
> SELECT
>   listing_name,
>   event_type,
>   COUNT(*) AS events
> FROM system.marketplace.listing_funnel_events
> GROUP BY 1, 2;
>
> -- 20. system.compute.node_types (Regional | 395d)
> -- Cloud instance vCPU/memory/GPU specs; join with clusters or node_timeline.
> SELECT
>   node_type,
>   core_count,
>   memory_mb
> FROM system.compute.node_types
> WHERE gpu_count = 0
> ORDER BY memory_mb DESC;
>
> -- 21. system.serving.served_entities (Regional)
> -- Model Serving endpoint/entity lifecycle history.
> SELECT
>   endpoint_name,
>   entity_name,
>   created_by
> FROM system.serving.served_entities
> WHERE delete_time IS NULL;
> ```

> [!question]- Spot the Bug / Quick Self-Check
> 1. `SELECT SUM(u.usage_quantity * lp.pricing.default) FROM system.billing.usage u JOIN system.billing.list_prices lp ON u.sku_name = lp.sku_name` — why is the USD total wildly inflated?
> 2. A dashboard queries `system.lakeflow.job_run_timeline` for multi-task job durations and counts rows to count runs. What are the two bugs?
> 3. An analyst joins `system.billing.usage` directly to `system.compute.clusters` on `cluster_id` and sees duplicate cost rows. Why?
> 4. A data engineer queries `system.query.history` for slow queries and sees `statement_text` masked (null/redacted). Why?
> 5. An admin queries `system.access.audit` from a US-East workspace expecting to see audit events from an EU-West workspace. Why are they missing?
>
> > [!success]- Reveal Fixes
> > 1. **`[SILENT BUG]`** — `list_prices` is **SCD Type 2**. You must join on `u.cloud = lp.cloud` AND `u.usage_start_time >= lp.price_start_time AND (u.usage_start_time < lp.price_end_time OR lp.price_end_time IS NULL)`.
> > 2. **`[SILENT BUG]`** — `job_run_timeline` logs **`0`** for duration on modern multi-task jobs (use **`job_task_run_timeline`**). Also, long runs are sliced into **hourly rows** — aggregate by `run_id` instead of counting rows.
> > 3. **`[SILENT BUG]`** — `system.compute.clusters` is **SCD Type 2** (classic clusters only) — deduplicate to the latest `change_time` via `QUALIFY ROW_NUMBER() OVER (PARTITION BY workspace_id, cluster_id ORDER BY change_time DESC) = 1`.
> > 4. **`[SILENT BUG]`** — `statement_text` is **masked by default** unless the caller is an Account Admin or a member of `databricks_pii_access`.
> > 5. **`[SILENT BUG]`** — Operational tables (`access`, `compute`, `lakeflow`, `query`, `storage`) are **Regional** — query from a workspace inside the EU-West region. (Only `system.billing.*` and `workspaces_latest` are Global.)

## Sources

1. [System tables reference | Databricks](https://docs.databricks.com/aws/en/admin/system-tables/)
2. [Jobs system table reference](https://docs.databricks.com/aws/en/admin/system-tables/jobs)
3. [System tables reference - Azure Databricks](https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/)
