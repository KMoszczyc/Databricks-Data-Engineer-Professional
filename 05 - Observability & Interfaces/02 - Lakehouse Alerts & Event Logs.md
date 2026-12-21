---
exam_sections: [4]
priority: 2
status: complete
tags: [databricks, de-pro, alerts, event-logs, monitoring, lakeflow, data-quality]
---

# Lakehouse Alerts & Event Logs

## Universal Rules (Memorize First)

1. **Two Pipeline Event Log Scopes:** Use **`event_log('<pipeline_id>')`** (or **`event_log(TABLE(cat.sch.tbl))`**) for a single pipeline (default hidden UC table readable only by `run_as` owner unless published). Use **`system.lakeflow.pipeline_events`** for region-wide cross-pipeline monitoring (retains **395 days** even after a pipeline is deleted!).
2. **3 Core `event_type` Values to Memorize:** **`flow_progress`** (expectation `passed_records`/`failed_records` + dataset `dropped_records`), **`planning_information`** (why an MV chose **`ROW_BASED`**, **`PARTITION_OVERWRITE`**, **`APPEND_ONLY`**, or **`GROUP_AGGREGATE`** vs. **`FULL_RECOMPUTE`**), and **`create_update` / `update_progress`** (lifecycle states & `level = 'ERROR'` crashes).
3. **Lakehouse Alerts v2 `empty_result_state` Rule:** Always set **`empty_result_state`** explicitly to **`OK`** or **`TRIGGERED`** — leaving it unset often defaults to **`ERROR`** on zero rows, and **`UNKNOWN` is deprecated** (avoid!).
4. **Automated Remediation & Job Branching:** Route soft DQ or KPI thresholds into Lakeflow Job **`If/else` condition tasks** (via SQL Task / `taskValues`) or Alert **Webhook** destinations triggering Jobs API `run-now`, rather than letting silent anomalies slip downstream.
5. **Match Monitoring Surface to Signal:** Cost spikes → `system.billing.usage` + `list_prices` · Data quality anomalies → `system.data_quality_monitoring.table_results` · Warehouse queueing/slow SQL → `system.query.history` + `warehouse_events` · Security/ACL changes → `system.access.audit` · Multi-task job runs → Jobs UI / Jobs API 2.2 / `system.lakeflow.job_task_run_timeline`.

---

## Tier 1: Must Know

### Decision Matrix: Observability & Alerting Surface Picker (Section 4 Blueprint)

| Signal to Monitor | Authoritative Source Table / Log | Alert / Action Mechanism |
| :--- | :--- | :--- |
| **Governed business KPIs** | Gold Metric Views / Materialized Views | Lakehouse Alert v2 on SQL Warehouse (`notification.retrigger_seconds` + Slack/PagerDuty/Email) |
| **Pipeline expectation violations** | `event_log('<id>')` or `system.lakeflow.pipeline_events` (`flow_progress`) | Parse `details:flow_progress.data_quality.expectations` + Lakehouse Alert |
| **Table freshness & anomaly signals** | `system.data_quality_monitoring.table_results` | Lakehouse Alert v2 (centralized — no per-table monitor polling!) |
| **DBU usage & cost spikes** | `system.billing.usage` + `list_prices` / `account_prices` | Lakehouse Alert v2 with `run_as` Service Principal (`empty_result_state: OK`) |
| **SQL warehouse / query health** | `system.query.history` + `system.compute.warehouse_events` | Track queueing, cold starts, spill, `read_io_cache_percent` |
| **Audit & security events** | `system.access.audit` (`service_name = 'unityCatalog'`) | Alert on `deleteTable`, `updatePermissions`, unauthorized denials |
| **AI agent / model quality** | Inference/payload tables + `system.serving.served_entities` | Lakehouse Alert v2 on error rate, latency, quality drift |
| **Job status, SLAs & branching** | Lakeflow Jobs UI + Jobs API 2.2 + `job_task_run_timeline` | Job `on_failure`, `on_duration_warning_threshold_exceeded`, `on_streaming_backlog_exceeded`, `If/else` branching |

### Core Exam Traps

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Expectation Metrics (`failed` vs. `dropped` vs. `FAIL UPDATE`)** | Alerting only on `dropped_records` when expectations are warn-only (`@dp.expect`) or fail-fast (`FAIL UPDATE`) | Parse per-rule `passed_records` & `failed_records` from `details:flow_progress.data_quality.expectations`, and `dropped_records` separately | **`[SILENT BUG]`** — Warn-only rules increment `failed_records` while `dropped_records = 0`. `ON VIOLATION FAIL UPDATE` aborts immediately without populating normal aggregate metrics! |
| **Event Log Access & Deletion** | Non-owners querying hidden default `event_log_{pipeline_id}`, or deleting a published event log table | Query **`system.lakeflow.pipeline_events`** across workspace, or explicitly publish event log to UC and **never delete it** | **`[ERROR]`** — Default hidden event log is readable only by the `run_as` user. Deleting a published event log (or its catalog/schema) breaks future pipeline updates! |
| **MV Full-Recompute Diagnosis** | Guessing why a Serverless MV is expensive/slow instead of checking the planner log | Query `event_type = 'planning_information'` (`details:planning_information.technique_information`) | **`[SUBOPTIMAL: Cost / Latency]`** — Directly reveals `FULL_RECOMPUTE` fallback reasons vs. `ROW_BASED`/`PARTITION_OVERWRITE`/`APPEND_ONLY`/`GROUP_AGGREGATE`. **`TOO_MANY_FILE_ACTIONS` counts every base-table file action — including writes filtered out by the MV's `WHERE` clause!** |
| **Alerts v2 `empty_result_state`** | Leaving `empty_result_state` unset on an anomaly query (`SELECT ... WHERE bad_rows > 0`), or picking `UNKNOWN` | Explicitly set **`empty_result_state: "OK"`** (or `"TRIGGERED"`); never use deprecated `"UNKNOWN"` | **`[SILENT BUG]`** *(false alarm)* — When unset, zero rows (healthy state!) commonly flips the alert state to **`ERROR`**. |
| **Alert `run_as` Identity** | Running production cost/audit alerts under a human developer's identity | Set **`run_as`** to a **Service Principal** with `USE CATALOG`/`USE SCHEMA`/`SELECT` on `system.*` and warehouse `CAN USE` | **`[ERROR]`** — Alerts fail immediately when the owner leaves or loses system-table grants. |
| **Job Branching vs. Hard Failure** | Using a single failing task instead of branching on soft DQ/business conditions | Use SQL/Python task → `taskValues` → **`If/else` condition task** (set `run_if: AT_LEAST_ONE_SUCCESS` on merge tasks) | **`[SUBOPTIMAL: Ops]`** — Branching lets pipelines quarantine/notify cleanly without halting valid downstream paths. |

> [!info]- Deep Dive: Anatomy of Pipeline Event Log JSON (`failed_records` vs. `dropped_records` vs. `FAIL UPDATE`)
> - **Warn-only (`@dp.expect` / no `ON VIOLATION`):** Retains bad rows in the target table. Increments per-rule `failed_records` inside `details:flow_progress.data_quality.expectations[]`, while dataset-level `dropped_records` stays **`0`**.
> - **Drop (`@dp.expect_or_drop` / `ON VIOLATION DROP ROW`):** Increments **both** per-rule `failed_records` and dataset-level `dropped_records`. If **1 row** violates **3 rules**, `failed_records` increments on all 3 rules — so `SUM(failed_records) >= dropped_records`!
> - **Fail (`@dp.expect_or_fail` / `ON VIOLATION FAIL UPDATE`):** Aborts the flow immediately with `level = 'ERROR'` before committing normal aggregate `flow_progress` counts.

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **`notification.retrigger_seconds` & Reminders** | Confusing legacy Alerts v1 `rearm` with Alerts v2 `notification.retrigger_seconds`, or expecting repeat pings by default | Omit `retrigger_seconds` (or set `0`) to notify **once** per `OK → TRIGGERED` transition; set e.g. `3600` to opt **in** to hourly reminders while `TRIGGERED` | **`[SUBOPTIMAL: Ops Noise]`** *(if set too low)* — Alerts v2 uses **`notification.retrigger_seconds`** (NOT `rearm_seconds` / legacy `rearm`). Default (`0`/omitted) notifies **once** per incident without spamming. Destinations: Email, Slack, Teams, PagerDuty, **Webhook**. |
| **Jobs UI & Built-in Streaming Notifications** | Writing custom polling scripts just for SLA overrun or streaming backlog alerts | Use Job **Notifications**: `on_failure`, `on_duration_warning_threshold_exceeded`, and `on_streaming_backlog_exceeded` (bytes/records/seconds/files) | **`[SUBOPTIMAL: Ops]`** — Built-in Jobs UI Matrix/Timeline views distinguish cluster startup wait vs. task execution time and repair history. |
| **`pipeline_events` Flow Grouping Bug** | Grouping `system.lakeflow.pipeline_events` by `origin.flow_name` without filtering internal sentinel | Filter `WHERE origin.flow_name != 'pipelines.flowTimeMetrics.missingFlowName'` | **`[SILENT BUG]`** — Internal sentinel inflates/pollutes per-flow metric dashboards (see [[01 - System Tables]]). |
| **AI Agent / Model Serving Monitoring** | Tracking LLM/agent quality without capturing payloads | Enable inference/payload logging tables + join with `system.serving.served_entities` & `system.billing.usage`; attach Lakehouse Alerts | **`[SUBOPTIMAL: Observability]`** — Catches latency spikes, error bursts, token cost drift, and quality regressions. |

> [!info]- Deep Dive: Designing False-Alarm-Proof Lakehouse Alerts v2
> - **Anomaly SQL vs. Metric-Threshold SQL:** Queries written as `SELECT bad_row FROM t WHERE is_bad` return **0 rows** when everything is healthy — leaving `empty_result_state` unset flips 0 rows to **`ERROR`**, so always set **`empty_result_state: "OK"`** (never deprecated `"UNKNOWN"`). Conversely, `SELECT COUNT(*) AS bad_cnt FROM t WHERE is_bad` always returns 1 row (`0`), making numeric threshold checks (`GREATER_THAN 0`) safe.
> - **Clean Notification Hygiene:** Leave `notification.retrigger_seconds` at `0`/omitted for single-page-per-incident alerts (or set e.g. `3600` for hourly reminders while `TRIGGERED`), enable `notify_on_ok: true` for auto-recovery visibility, and always set `run_as` to a **Service Principal**.

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **`event_log(TABLE(...))` Shortcut** | Don't know a table's owning `pipeline_id` UUID | Run `SELECT * FROM event_log(TABLE(prod.silver.orders));` | **`[ERROR]`** *(if queried by non-owner without publishing)* — Resolves the owning Lakeflow Pipeline event log directly from any target ST/MV name. |
> | **Alerts v2 API `parent_path`** | Attempting to move an alert by patching `parent_path` via `/api/2.0/alerts/{id}` | Set `parent_path` correctly at creation — it is **immutable** afterward | **`[ERROR]`** *(API rejects patch)* — See [[04 - Databricks REST API & SDK]] and `databricks alerts-v2` in [[03 - Databricks CLI]]. |
> | **Unattended Structured Streaming Metrics** | Checking `query.lastProgress` on a standalone job (not LDP) | Register a **`StreamingQueryListener`** (`onQueryProgress`) to log `stateOperators` metrics durably | **`[SILENT BUG]`** *(lost history)* — `lastProgress` is `None` before batch 0; `recentProgress` holds only 100 batches in RAM ([[02 - Structured Streaming]]). |

---

> [!example]- Pipeline Event Log SQL Recipes (`flow_progress` Expectations, `planning_information`, Errors)
> ```sql
> -- 1. Per-rule expectation metrics for the LATEST update (passed_records vs failed_records)
> -- Use event_log('<pipeline_id>'), event_log(TABLE(cat.sch.tbl)), or system.lakeflow.pipeline_events (cross-pipeline)
> WITH latest_update AS (
>   SELECT origin.update_id AS latest_update_id
>   FROM event_log('<pipeline_id>')                    -- hidden table readable by run_as user only (publish or use system table for others!)
>   WHERE event_type = 'create_update'
>   ORDER BY timestamp DESC
>   LIMIT 1
> )
> SELECT
>   exp.dataset,
>   exp.name AS expectation_name,
>   SUM(exp.passed_records) AS passed_records,
>   SUM(exp.failed_records) AS failed_records          -- incremented even for warn-only @dp.expect rules!
> FROM (
>   SELECT
>     explode(
>       from_json(
>         details:flow_progress.data_quality.expectations,
>         'array<struct<name:string, dataset:string, passed_records:bigint, failed_records:bigint>>'
>       )
>     ) AS exp
>   FROM event_log('<pipeline_id>'), latest_update
>   WHERE event_type = 'flow_progress'
>     AND origin.update_id = latest_update.latest_update_id
> )
> GROUP BY exp.dataset, exp.name;
>
> -- 2. Dataset-level dropped rows (separate JSON field from per-rule failed_records!)
> SELECT
>   timestamp,
>   origin.flow_name,
>   TRY_CAST(details:flow_progress.data_quality.dropped_records AS BIGINT) AS dropped_records
> FROM event_log('<pipeline_id>')
> WHERE event_type = 'flow_progress'
>   AND details:flow_progress.data_quality.dropped_records IS NOT NULL;
>
> -- 3. Diagnose why a Serverless Materialized View fell back to FULL_REFRESH
> SELECT
>   timestamp,
>   origin.flow_name,
>   details:planning_information.technique_information AS planner_details
> FROM event_log('<pipeline_id>')
> WHERE event_type = 'planning_information'            -- ROW_BASED | PARTITION_OVERWRITE | APPEND_ONLY | GROUP_AGGREGATE vs. FULL_RECOMPUTE
> ORDER BY timestamp DESC
> LIMIT 20;
> ```

> [!example]- Lakehouse Alert v2 (CLI JSON) & Cost / DQ Anomaly SQL Queries
> ```sql
> -- Anomaly / DQ Alert query: returns rows ONLY when a problem exists (pair with empty_result_state = "OK"!)
> SELECT
>   catalog_name, schema_name, table_name, status, event_time
> FROM system.data_quality_monitoring.table_results
> WHERE status = 'UNHEALTHY'
>   AND event_time >= current_timestamp() - INTERVAL 1 HOUR;
> ```
>
> ```bash
> # Create Lakehouse Alert v2 via Databricks CLI (executes as Service Principal!)
> # empty_result_state: "OK" | "TRIGGERED" (unset often defaults to ERROR on 0 rows; avoid deprecated "UNKNOWN")
> # retrigger_seconds: default 0/omitted (notify ONCE per OK -> TRIGGERED transition); set >0 for repeat reminders while TRIGGERED
> databricks alerts-v2 create-alert --json '{
>   "display_name": "DQ Anomaly Alert",
>   "warehouse_id": "<sql_warehouse_id>",
>   "query_text": "SELECT table_name FROM system.data_quality_monitoring.table_results WHERE status = '\''UNHEALTHY'\'' AND event_time >= current_timestamp() - INTERVAL 1 HOUR",
>   "run_as": { "service_principal_name": "<sp_application_id>" },
>   "schedule": { "quartz_cron_schedule": "0 0 * * * ?", "timezone_id": "UTC" },
>   "evaluation": {
>     "source": { "name": "table_name" },
>     "comparison_operator": "NOT_EQUAL",
>     "threshold": { "value": { "string_value": "" } },
>     "empty_result_state": "OK",
>     "notification": {
>       "notify_on_ok": true,
>       "retrigger_seconds": 3600,
>       "subscriptions": [{ "destination_id": "<webhook_or_slack_dest_id>" }]
>     }
>   }
> }'
> ```

> [!question]- Spot the Bug / Quick Self-Check (Multi-Topic Scenarios)
> 1. **Silent Zero-Drop Alert:** A pipeline uses warn-only `@dp.expect("valid_zip", ...)` and one critical `@dp.expect_or_fail("non_null_id", ...)`. An alert watches *only* `details:flow_progress.data_quality.dropped_records > 0`. Why does it miss both violations?
> 2. **Event Log Permission Denied + Deletion:** An on-call SRE cannot query `event_log('<pipeline_id>')`, so an admin publishes the event log to UC and later drops the published table during schema cleanup. What happens?
> 3. **False Alert Storm on Healthy Data:** A DQ alert runs `SELECT bad_row_id FROM dq_issues WHERE created_at >= current_timestamp() - INTERVAL 1 HOUR` with `empty_result_state` omitted (and another team sets `"UNKNOWN"`). Why do both cause trouble?
> 4. **Costly MV Full Recompute Mystery:** A Serverless Materialized View suddenly takes 40 minutes instead of 2 minutes every hour, with zero Python errors in the UI. Which exact `event_type` reveals *why*, and what common cause appears?
> 5. **Human-Owned Alert + Group Metric Skew:** A cost alert executes under a departing engineer's identity, and a `system.lakeflow.pipeline_events` dashboard groups directly by `origin.flow_name` without filtering. List both issues.
>
> > [!success]- Reveal Fixes
> > 1. **`[SILENT BUG]`** — Warn-only `@dp.expect` retains bad rows (increments `failed_records` inside `details:flow_progress.data_quality.expectations`, keeping `dropped_records = 0`). `FAIL UPDATE` aborts the update immediately before emitting normal summary counts.
> > 2. **`[ERROR]`** — Default hidden `event_log_{id}` is readable **only by the `run_as` user** (use **`system.lakeflow.pipeline_events`** for cross-team access). **Never delete** a published event log table or its catalog/schema — future pipeline updates fail!
> > 3. **`[SILENT BUG]` / False Alarms** — Omitting `empty_result_state` often flips zero rows (healthy state!) to **`ERROR`**. Setting **`UNKNOWN`** uses a deprecated state — always explicitly set **`OK`** or **`TRIGGERED`**.
> > 4. Query **`event_type = 'planning_information'`** (`details:planning_information.technique_information` — shows `ROW_BASED`/`PARTITION_OVERWRITE`/`APPEND_ONLY`/`GROUP_AGGREGATE` vs. `FULL_RECOMPUTE`). Common full-recompute reasons: `TOO_MANY_FILE_ACTIONS` *(counts even filtered-out base writes!)*, missing Row Tracking/Deletion Vectors, `WITH RECURSIVE`, or reading a view with expectations.
> > 5. **(1) `[ERROR]`** — Use a **Service Principal** `run_as` identity with UC `system.*` grants + warehouse `CAN USE`. **(2) `[SILENT BUG]`** — Exclude `origin.flow_name = 'pipelines.flowTimeMetrics.missingFlowName'` when grouping flow metrics.

## Sources

1. [Monitor Lakeflow pipelines with the event log](https://docs.databricks.com/aws/en/ldp/monitor-event-log)
2. [Databricks SQL / Lakehouse Alerts v2](https://docs.databricks.com/aws/en/sql/user/alerts/)
3. [Notifications & monitoring in Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/job-notifications)
4. Internal links: [[01 - System Tables]] · [[01 - Lakeflow Declarative Pipelines]] · [[03 - Databricks CLI]] · [[04 - Databricks REST API & SDK]] · [[02 - Structured Streaming]]
