---
exam_sections: [4]
priority: 2
status: complete
tags: [databricks, de-pro, alerts, event-logs, monitoring, lakeflow, data-quality]
---

# Lakehouse Alerts & Event Logs

## Universal Rules (Memorize First)

1. **Two Pipeline Event Log Scopes:** Use **`event_log('<pipeline_id>')`** (or **`event_log(TABLE(cat.sch.tbl))`**) for a single pipeline (default hidden UC table readable only by `run_as` owner unless published). Use **`system.lakeflow.pipeline_events`** for region-wide cross-pipeline monitoring (retains **395 days** even after a pipeline is deleted!).
2. **3 Core `event_type` Values to Memorize:** **`flow_progress`** (expectation `passed_records`/`failed_records` + dataset `dropped_records`), **`planning_information`** (why an MV chose `INCREMENTAL_REFRESH` vs. `FULL_REFRESH`), and **`create_update` / `update_progress`** (lifecycle states & `level = 'ERROR'` crashes).
3. **Lakehouse Alerts v2 `empty_result_state` Rule:** Always set **`empty_result_state`** explicitly to **`OK`** or **`TRIGGERED`** — leaving it unset often defaults to **`ERROR`** on zero rows, and **`UNKNOWN` is deprecated** (avoid!).
4. **Automated Remediation & Job Branching:** Route soft DQ or KPI thresholds into Lakeflow Job **`If/else` condition tasks** (via SQL Task / `taskValues`) or Alert **Webhook** destinations triggering Jobs API `run-now`, rather than letting silent anomalies slip downstream.
5. **Match Monitoring Surface to Signal:** Cost spikes → `system.billing.usage` + `list_prices` · Data quality anomalies → `system.data_quality_monitoring.table_results` · Warehouse queueing/slow SQL → `system.query.history` + `warehouse_events` · Security/ACL changes → `system.access.audit` · Multi-task job runs → Jobs UI / Jobs API 2.2 / `system.lakeflow.job_task_run_timeline`.

---

## Tier 1: Must Know

### Decision Matrix: Observability & Alerting Surface Picker (Section 4 Blueprint)

| Signal to Monitor | Authoritative Source Table / Log | Alert / Action Mechanism |
| :--- | :--- | :--- |
| **Governed business KPIs** | Gold Metric Views / Materialized Views | Lakehouse Alert v2 on SQL Warehouse (`rearm` cooldown + Slack/PagerDuty/Email) |
| **Pipeline expectation violations** | `event_log('<id>')` or `system.lakeflow.pipeline_events` (`flow_progress`) | Parse `details:flow_progress:data_quality:expectations` + Lakehouse Alert |
| **Table freshness & anomaly signals** | `system.data_quality_monitoring.table_results` | Lakehouse Alert v2 (centralized — no per-table monitor polling!) |
| **DBU usage & cost spikes** | `system.billing.usage` + `list_prices` / `account_prices` | Lakehouse Alert v2 with `run_as` Service Principal (`empty_result_state: OK`) |
| **SQL warehouse / query health** | `system.query.history` + `system.compute.warehouse_events` | Track queueing, cold starts, spill, `read_io_cache_percent` |
| **Audit & security events** | `system.access.audit` (`service_name = 'unityCatalog'`) | Alert on `deleteTable`, `updatePermissions`, unauthorized denials |
| **AI agent / model quality** | Inference/payload tables + `system.serving.served_entities` | Lakehouse Alert v2 on error rate, latency, quality drift |
| **Job status, SLAs & branching** | Lakeflow Jobs UI + Jobs API 2.2 + `job_task_run_timeline` | Job `on_failure`, `on_duration_warning_threshold_exceeded`, `on_streaming_backlog_exceeded`, `If/else` branching |

### Core Exam Traps

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Expectation Metrics (`failed` vs. `dropped` vs. `FAIL UPDATE`)** | Alerting only on `dropped_records` when expectations are warn-only (`@dp.expect`) or fail-fast (`FAIL UPDATE`) | Parse per-rule `passed_records` & `failed_records` from `details:flow_progress:data_quality:expectations`, and `dropped_records` separately | **`[SILENT BUG]`** — Warn-only rules increment `failed_records` while `dropped_records = 0`. `ON VIOLATION FAIL UPDATE` aborts immediately without populating normal aggregate metrics! |
| **Event Log Access & Deletion** | Non-owners querying hidden default `event_log_{pipeline_id}`, or deleting a published event log table | Query **`system.lakeflow.pipeline_events`** across workspace, or explicitly publish event log to UC and **never delete it** | **`[ERROR]`** — Default hidden event log is readable only by the `run_as` user. Deleting a published event log (or its catalog/schema) breaks future pipeline updates! |
| **MV Full-Recompute Diagnosis** | Guessing why a Serverless MV is expensive/slow instead of checking the planner log | Query `event_type = 'planning_information'` (`details:planning_information:technique_information`) | **`[SUBOPTIMAL: Cost / Latency]`** — Directly reveals `FULL_REFRESH` fallback reasons (e.g., `TOO_MANY_FILE_ACTIONS`, missing Row Tracking, `WITH RECURSIVE`). |
| **Alerts v2 `empty_result_state`** | Leaving `empty_result_state` unset on an anomaly query (`SELECT ... WHERE bad_rows > 0`), or picking `UNKNOWN` | Explicitly set **`empty_result_state: "OK"`** (or `"TRIGGERED"`); never use deprecated `"UNKNOWN"` | **`[SILENT BUG]` / False Alarm** — When unset, zero rows (healthy state!) commonly flips the alert state to **`ERROR`**. |
| **Alert `run_as` Identity** | Running production cost/audit alerts under a human developer's identity | Set **`run_as`** to a **Service Principal** with `USE CATALOG`/`USE SCHEMA`/`SELECT` on `system.*` and warehouse `CAN USE` | **`[ERROR]`** — Alerts fail immediately when the owner leaves or loses system-table grants. |
| **Job Branching vs. Hard Failure** | Using a single failing task instead of branching on soft DQ/business conditions | Use SQL/Python task → `taskValues` → **`If/else` condition task** (set `run_if: AT_LEAST_ONE_SUCCESS` on merge tasks) | **`[SUBOPTIMAL: Ops]`** — Branching lets pipelines quarantine/notify cleanly without halting valid downstream paths. |

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **`rearm` & Alert Storms** | Paging on-call every 5 minutes while an outage persists | Configure **`rearm`** (cooldown in seconds before re-notifying while still `TRIGGERED`) | **`[SUBOPTIMAL: Ops Noise]`** — Notification destinations include Email, Slack, Teams, PagerDuty, and generic **Webhook**. |
| **Jobs UI & Built-in Streaming Notifications** | Writing custom polling scripts just for SLA overrun or streaming backlog alerts | Use Job **Notifications**: `on_failure`, `on_duration_warning_threshold_exceeded`, and `on_streaming_backlog_exceeded` (bytes/records/seconds/files) | Built-in Jobs UI Matrix/Timeline views distinguish cluster startup wait vs. task execution time and repair history. |
| **`pipeline_events` Flow Grouping Bug** | Grouping `system.lakeflow.pipeline_events` by `origin.flow_name` without filtering internal sentinel | Filter `WHERE origin.flow_name != 'pipelines.flowTimeMetrics.missingFlowName'` | **`[SILENT BUG]`** — Internal sentinel inflates/pollutes per-flow metric dashboards (see [[01 - System Tables]]). |
| **AI Agent / Model Serving Monitoring** | Tracking LLM/agent quality without capturing payloads | Enable inference/payload logging tables + join with `system.serving.served_entities` & `system.billing.usage`; attach Lakehouse Alerts | Catches latency spikes, error bursts, token cost drift, and quality regressions. |

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **`event_log(TABLE(...))` Shortcut** | Don't know a table's owning `pipeline_id` UUID | Run `SELECT * FROM event_log(TABLE(prod.silver.orders));` | Resolves the owning Lakeflow Pipeline event log directly from any target ST/MV name. |
> | **Alerts v2 API `parent_path`** | Attempting to move an alert by patching `parent_path` via `/api/2.0/alerts/{id}` | Set `parent_path` correctly at creation — it is **immutable** afterward | See [[04 - Databricks REST API & SDK]] and `databricks alerts-v2` in [[03 - Databricks CLI]]. |
> | **Unattended Structured Streaming Metrics** | Checking `query.lastProgress` on a standalone job (not LDP) | Register a **`StreamingQueryListener`** (`onQueryProgress`) to log `stateOperators` metrics durably | `lastProgress` is `None` before batch 0; `recentProgress` holds only 100 batches in RAM ([[02 - Structured Streaming]]). |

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
>         details:flow_progress:data_quality:expectations,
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
>   CAST(details:flow_progress:data_quality.dropped_records AS BIGINT) AS dropped_records
> FROM event_log('<pipeline_id>')
> WHERE event_type = 'flow_progress'
>   AND details:flow_progress:data_quality.dropped_records IS NOT NULL;
>
> -- 3. Diagnose why a Serverless Materialized View fell back to FULL_REFRESH
> SELECT
>   timestamp,
>   origin.flow_name,
>   details:planning_information:technique_information AS planner_details
> FROM event_log('<pipeline_id>')
> WHERE event_type = 'planning_information'            -- shows INCREMENTAL_REFRESH vs FULL_REFRESH + reason (e.g. TOO_MANY_FILE_ACTIONS)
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
>     "empty_result_state": "OK",                      // CRITICAL: default unset often marks zero rows as ERROR! Avoid deprecated "UNKNOWN"!
>     "notification": {
>       "rearm_seconds": 3600                          // cooldown between repeat notifications while staying TRIGGERED
>     }
>   }
> }'
> ```

> [!question]- Spot the Bug / Quick Self-Check (Multi-Topic Scenarios)
> 1. **Silent Zero-Drop Alert:** A pipeline uses warn-only `@dp.expect("valid_zip", ...)` and one critical `@dp.expect_or_fail("non_null_id", ...)`. An alert watches *only* `details:flow_progress:data_quality.dropped_records > 0`. Why does it miss both violations?
> 2. **Event Log Permission Denied + Deletion:** An on-call SRE cannot query `event_log('<pipeline_id>')`, so an admin publishes the event log to UC and later drops the published table during schema cleanup. What happens?
> 3. **False Alert Storm on Healthy Data:** A DQ alert runs `SELECT bad_row_id FROM dq_issues WHERE created_at >= current_timestamp() - INTERVAL 1 HOUR` with `empty_result_state` omitted (and another team sets `"UNKNOWN"`). Why do both cause trouble?
> 4. **Costly MV Full Recompute Mystery:** A Serverless Materialized View suddenly takes 40 minutes instead of 2 minutes every hour, with zero Python errors in the UI. Which exact `event_type` reveals *why*, and what common cause appears?
> 5. **Human-Owned Alert + Group Metric Skew:** A cost alert executes under a departing engineer's identity, and a `system.lakeflow.pipeline_events` dashboard groups directly by `origin.flow_name` without filtering. List both issues.
>
> > [!success]- Reveal Fixes
> > 1. **`[SILENT BUG]`** — Warn-only `@dp.expect` retains bad rows (increments `failed_records` inside `details:flow_progress:data_quality:expectations`, keeping `dropped_records = 0`). `FAIL UPDATE` aborts the update immediately before emitting normal summary counts.
> > 2. **`[ERROR]`** — Default hidden `event_log_{id}` is readable **only by the `run_as` user** (use **`system.lakeflow.pipeline_events`** for cross-team access). **Never delete** a published event log table or its catalog/schema — future pipeline updates fail!
> > 3. **`[SILENT BUG]` / False Alarms** — Omitting `empty_result_state` often flips zero rows (healthy state!) to **`ERROR`**. Setting **`UNKNOWN`** uses a deprecated state — always explicitly set **`OK`** or **`TRIGGERED`**.
> > 4. Query **`event_type = 'planning_information'`** (`details:planning_information:technique_information`). Common full-recompute reasons: `TOO_MANY_FILE_ACTIONS`, missing Row Tracking/Deletion Vectors, `WITH RECURSIVE`, or reading a view with expectations.
> > 5. **(1) `[ERROR]`** — Use a **Service Principal** `run_as` identity with UC `system.*` grants + warehouse `CAN USE`. **(2) `[SILENT BUG]`** — Exclude `origin.flow_name = 'pipelines.flowTimeMetrics.missingFlowName'` when grouping flow metrics.

## Sources

1. [Monitor Lakeflow pipelines with the event log](https://docs.databricks.com/aws/en/ldp/monitor-event-log)
2. [Databricks SQL / Lakehouse Alerts v2](https://docs.databricks.com/aws/en/sql/user/alerts/)
3. [Notifications & monitoring in Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/job-notifications)
4. Internal links: [[01 - System Tables]] · [[01 - Lakeflow Declarative Pipelines]] · [[03 - Databricks CLI]] · [[04 - Databricks REST API & SDK]] · [[02 - Structured Streaming]]
