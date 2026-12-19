---
exam_sections: [1, 4, 8]
priority: 2
status: complete
tags: [databricks, de-pro, rest-api, sdk, automation]
---

# Databricks REST API & SDK

## Universal Rules (Memorize First)

1. **Request Structure & Auth:** Combine `https://<workspace-url>` (or account console URL + `account_id`), HTTP method, versioned path (`/api/2.x/...`), and `Authorization: Bearer <token>`. For unattended production/CI/CD automation, prefer **OAuth M2M (service principal)** over Personal Access Tokens (PATs).
2. **Rate Limits (`HTTP 429 Too Many Requests`):** Limits are enforced **per endpoint and per workspace**. Honor `Retry-After` (when present) and retry with **exponential backoff + random jitter** (capped by max retries & max wait).
3. **Token Pagination (`next_page_token` / `page_token`):** Omit `page_token` on the first request; pass previous `next_page_token` as `page_token` while keeping all other params identical. **Keep paging even if an intermediate page returns zero results**; stop only when `next_page_token` is omitted or empty. Page-size param names vary (`limit`, `page_size`, `max_results`; some older UC `LIST` endpoints only paginate if `max_results` is passed, e.g., `max_results=0`).
4. **Trimming Payloads & Jobs API 2.2 Defaults:** Leave `expand_tasks=false` on `jobs/list` when unneeded. In **Jobs API 2.2**, queueing is **enabled by default** (`queue.enabled: false` to disable) and `jobs/get` / `jobs/runs/get` paginate arrays (`tasks`, `job_clusters`, `environments`, `parameters`) at 100 items.
5. **HTTP Verb Trap:** Jobs API is RPC-style (`jobs/update`, `jobs/reset`, `jobs/delete`, `jobs/runs/repair` are all **`POST`**). Newer RESTful APIs use `PATCH` (partial update: `repos/{id}`, `alerts/{id}`, `permissions/...`), `PUT` (full replace / raw upload: `pipelines/{id}`, `fs/files{path}`), and `DELETE`.
6. **SDK vs. Raw REST vs. DABs:** Use **DABs** for declarative multi-env resource deployment. Use **`databricks-sdk`** (`WorkspaceClient` / `AccountClient`) for Python monitoring & automation — it handles unified OAuth auth, automatic `next_page_token` iterators, automatic `HTTP 429` `Retry-After` + exponential backoff + jitter, and async **`Wait` `.result()`** waiters. Reserve raw REST for non-SDK external callers/webhooks.

---

## Tier 1: Must Know

### Decision Matrix: Automation Interface Picker

| Interface | Best Use Case | Pagination & `429` Retries | Async Job Waiters | Multi-Env IaC Diff? |
| :--- | :--- | :--- | :--- | :--- |
| **Declarative Automation Bundles** | Deploying jobs/pipelines/schemas across `dev` / `staging` / `prod` | Handled by CLI | `bundle run` waits by default (`--no-wait` opt) | **Yes** (`plan` / `deploy`) |
| **Databricks CLI** | Shell scripts, CI/CD pipelines, quick interactive admin ops | Handled internally (`-o json`) | Optional `--no-wait` | Via `bundle` group |
| **Python SDK (`databricks-sdk`)** | Python apps, monitoring/repair scripts, custom orchestration | **Automatic** (generators + `Retry-After` backoff/jitter) | **`Wait[T]`** (`.result()` / `run_now_and_wait()`) | No (imperative) |
| **Raw REST API** | External orchestrators (Airflow/webhooks) or non-SDK languages | **Manual** (`next_page_token` + `429` backoff/jitter) | **Manual** polling loop | No (imperative) |

### 1. Lakeflow Jobs API (`/api/2.2/jobs/...`) — *Highest Frequency*

Databricks recommends **Jobs API 2.2** for all new and existing clients. Two **2.2 vs. 2.1 differences** make prime exam questions:
1. **Queueing default flipped:** In **2.2**, job queueing is **enabled by default** (set `queue.enabled: false` to disable); in 2.0/2.1, queueing was disabled by default.
2. **Large-job pagination (> 100 elements):** In **2.2**, `jobs/get` and `jobs/runs/get` paginate array fields (`tasks`, `job_clusters`, `environments`, `parameters`) at 100 items per page via `next_page_token` / `page_token`. Meanwhile, `jobs/list` and `jobs/runs/list` removed root-level `has_more` — check for `next_page_token` instead.

| Endpoint | HTTP | Key Params / Payload Fields | What It Does & Exam Traps |
| :--- | :--- | :--- | :--- |
| `/api/2.2/jobs/create` | `POST` | `name`, `tasks`, `environments`, `run_as`, `queue`, `trigger`, `schedule`, `budget_policy_id` | Registers a saved Lakeflow Job and returns `job_id`. |
| `/api/2.2/jobs/get` | `GET` | `job_id`, `page_token` | Fetches a single job's settings; paginates `tasks`/`job_clusters`/`environments`/`parameters` past 100 elements. |
| `/api/2.2/jobs/list` | `GET` | `name`, `limit`, `page_token`, `expand_tasks` | **`[SILENT BUG]`** *(truncated tasks)* — Lists saved jobs (default `expand_tasks=false`). Even with `expand_tasks=true`, it never returns tasks past the first 100 — call `jobs/get` to paginate them. |
| `/api/2.2/jobs/update` | `POST` | `job_id`, `new_settings`, `fields_to_remove` | **Partial edit** of specific job settings without touching omitted fields. |
| `/api/2.2/jobs/reset` | `POST` | `job_id`, `new_settings` | **`[SILENT BUG]`** *(wiped fields)* — **Full overwrite** of all job settings; omitting `schedule` or `tasks` wipes them out. |
| `/api/2.2/jobs/delete` | `POST` | `job_id` | **`[ERROR]`** if called with `DELETE` — Jobs API is RPC-style (`POST`, not `DELETE`). |
| `/api/2.2/jobs/run-now` | `POST` | `job_id`, `job_parameters`, `notebook_params`, `idempotency_token` | **`[SILENT BUG]`** *(duplicate runs on retry)* — Pass **`idempotency_token`** (up to 64 chars) so network-timeout retries never launch duplicate runs. Returns `run_id`. |
| `/api/2.2/jobs/runs/submit` | `POST` | `run_name`, `tasks`, `environments`, `idempotency_token` | **`[SUBOPTIMAL: Prod]`** — Triggers a **one-time ephemeral run** without saving a job. No retries and no serverless auto-optimization. |
| `/api/2.2/jobs/runs/get` | `GET` | `run_id`, `include_history`, `page_token`, `only_latest` | Polls run status (`life_cycle_state`, `result_state`), task statuses, and repair history (`include_history` default `false`). For `For each` tasks, `only_latest=true` paginates `iterations`. |
| `/api/2.2/jobs/runs/list` | `GET` | `job_id`, `active_only`, `completed_only`, `start_time_from`, `page_token` | **`[SILENT BUG]`** if checking `has_more` (removed in 2.2) — Check `next_page_token` instead. |
| `/api/2.2/jobs/runs/repair` | `POST` | `run_id`, `rerun_all_failed_tasks` or `rerun_tasks`, `latest_repair_id`, `job_parameters` | **`[SUBOPTIMAL: Cost]`** if skipped — Re-runs **only** failed/specified tasks and dependents with optional **parameter overrides**. Pass `latest_repair_id` on subsequent repairs for sequential ordering. |
| `/api/2.2/jobs/runs/get-output` | `GET` | `run_id` *(must be the single **task** `run_id`)* | **`[ERROR]`** *(wrong ID / expired)* — Retrieves `notebook_output.result` (`dbutils.notebook.exit()`) and error tracebacks. **5 MB cap**, expires after **60 days**, and fails if given the top-level multi-task `run_id`. |
| `/api/2.2/jobs/runs/export` | `GET` | `run_id`, `views_to_export` (`CODE`, `DASHBOARDS`, `ALL`) | Exports rendered notebook views/HTML from a run (distinct from `get-output`, which returns structured exit values/errors). |
| `/api/2.2/jobs/runs/cancel` & `/cancel-all` | `POST` | `run_id` / `job_id` | Asynchronously cancels a single active run or all active runs of a job. |

### 2. Lakeflow Pipelines API (`/api/2.0/pipelines/...`)

| Endpoint | HTTP | Key Params / Payload Fields | What It Does & Exam Traps |
| :--- | :--- | :--- | :--- |
| `/api/2.0/pipelines` | `POST` / `GET` | `name`, `catalog`, `schema`, `serverless`, `libraries`, `continuous`, `channel` | Creates a new pipeline or lists pipelines (`filter`, `max_results`, `page_token`). |
| `/api/2.0/pipelines/{pipeline_id}` | `GET` / `PUT` / `DELETE` | `pipeline_id` | Retrieves state/latest updates, updates pipeline definition (`PUT` replaces full config), or deletes a pipeline. |
| `/api/2.0/pipelines/{pipeline_id}/updates` | `POST` / `GET` | `full_refresh`, `validate_only`, `refresh_selection`, `full_refresh_selection`, `cause` | Starts a pipeline update or lists historical updates. **Exam focus:** `validate_only: true` checks the DAG without processing data; `full_refresh_selection` recomputes only named tables. |
| `/api/2.0/pipelines/{pipeline_id}/updates/{update_id}` | `GET` | `pipeline_id`, `update_id` | Polls a specific update's state (`COMPLETED`, `FAILED`, `WAITING_FOR_RESOURCES`). |
| `/api/2.0/pipelines/{pipeline_id}/stop` | `POST` | `pipeline_id` | Stops a currently running continuous or triggered pipeline update. |
| `/api/2.0/pipelines/{pipeline_id}/events` | `GET` | `filter`, `max_results`, `order_by`, `page_token` | Programmatically queries the pipeline event log (e.g., `event_type = 'flow_progress'` for expectation counts, `planning_information` for MV refresh diagnostics). |

### 3. Databricks Python SDK (`databricks.sdk`) — Monitoring & Automation

| Method / Feature | Return / Behavior | Exam Trap & Outcome Tag |
| :--- | :--- | :--- |
| **`WorkspaceClient()`** / **`AccountClient(account_id=...)`** | Unified auth precedence: explicit args → env vars (`DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`/`SECRET`) → `~/.databrickscfg` profile → notebook default | **`[SUBOPTIMAL: Security]`** — Prefer OAuth M2M env vars over hardcoded PATs in automation. Use `AccountClient` for account-level SCIM/metastores. |
| **`w.jobs.run_now(job_id=...)`** & **`w.pipelines.start_update(...)`** | Returns an async **`Wait[Run]`** / **`Wait`** object (does **not** block by default!) | **`[SILENT BUG]`** — Checking success immediately without calling **`.result(timeout=...)`** (or `w.jobs.run_now_and_wait(...)`) misses job failures! |
| **`w.jobs.list()` / `list_runs()` / `w.pipelines.list_pipeline_events()`** | Returns lazy Python **iterators/generators** auto-paging `next_page_token` (including empty pages) | **`[SUBOPTIMAL]`** — Do not write manual `page_token` loops with the SDK; iterate directly (`for r in w.jobs.list_runs(...):`). |
| **`w.jobs.get_run(run_id=...)` & `get_run_output(task_run_id)`** | Fetches run metadata, task states & single-task exit output / error tracebacks | **`[ERROR]`** — Passing parent multi-task `run_id` to `get_run_output` fails (pass child **task** `run_id`; 5 MB / 60-day cap). |
| **`w.jobs.repair_run(run_id=..., ...)`** | Reruns only failed/specified tasks with optional `job_parameters` overrides & `latest_repair_id` | **`[SUBOPTIMAL: Cost]`** — Cheaper than calling `run_now()` to restart succeeded upstream tasks. |
| **Built-in `HTTP 429` / `5xx` Retry** | Automatically honors `Retry-After` and retries with exponential backoff + random jitter | Eliminates fragile hand-rolled retry loops required with raw `requests`. |

> [!info]- Deep Dive: Production Pagination, `HTTP 429` Backoff+Jitter & Idempotent Job Triggering
> - **Empty Intermediate Pages:** Databricks list endpoints can return `results: []` alongside a **non-empty `next_page_token`** (e.g., when server-side filters skip a shard). Always loop `while next_page_token:` and stop **only** when `next_page_token` is absent or empty.
> - **Retry-Safe Triggering (`idempotency_token`):** If `POST /api/2.2/jobs/run-now` times out *after* the server queued the job, blindly retrying launches a **duplicate run**. Passing a client-generated `idempotency_token` (up to 64 chars) guarantees the server returns the original `run_id` on retry.
> - **Why `databricks-sdk` Wins in Python:** `WorkspaceClient` handles unified OAuth auth, `next_page_token` generators (including empty intermediate pages), `HTTP 429` `Retry-After` + exponential backoff + jitter, and async `Wait.result()` waiters out of the box.

---

## Tier 2: Should Know

### 3. Databricks Git Folders / Repos API (`/api/2.0/repos/...`)

| Endpoint | HTTP | Key Params / Payload Fields | What It Does & Exam Traps |
| :--- | :--- | :--- | :--- |
| `/api/2.0/repos` | `POST` | `url`, `provider`, `path`, `sparse_checkout` | Creates a Git folder linked to a remote repo. **Trap:** `sparse_checkout` can only be enabled at creation time — never toggled later. |
| `/api/2.0/repos/{id}` | `PATCH` | `branch` **or** `tag` *(mutually exclusive)* | Pulls the latest commit or switches branch/tag in CI/CD. **Traps:** (1) Passing `tag` enters detached `HEAD`; (2) **uncommitted workspace changes are permanently destroyed without warning**. |
| `/api/2.0/repos/{id}` | `GET` / `DELETE` | `id` | Inspects Git metadata or deletes the workspace folder (remote Git repo is unaffected). Note: `GET /api/2.0/repos` is deprecated — use `GET /api/2.0/workspace/list` filtering for `REPO` / `is_git_folder`. |

### 4. Lakehouse Alerts API (`/api/2.0/alerts/...`)

| Endpoint | HTTP | Key Params / Payload Fields | What It Does & Exam Traps |
| :--- | :--- | :--- | :--- |
| `/api/2.0/alerts` | `POST` / `GET` | `query_text`, `schedule`, `evaluation`, `run_as`, `parent_path`, `notification` | **`[ERROR]`** if patching `parent_path` later (immutable after creation). Creates or lists SQL Alerts v2; `run_as` sets execution identity. |
| `/api/2.0/alerts/{id}` | `GET` / `PATCH` / `DELETE` | `id`, `update_mask` | **`[SILENT BUG]`** *(false `ERROR` state)* — If `empty_result_state` is unset, an empty query result marks the alert `ERROR`. Use `notification.retrigger_seconds` (`0`/omitted = notify **once** per incident). |

### 5. Files API for Unity Catalog Volumes (`/api/2.0/fs/...`)

Replaces legacy `/api/2.0/dbfs/...` for governed files in `/Volumes/<catalog>/<schema>/<volume>/...`.

| Endpoint | HTTP | Key Details & Exam Traps |
| :--- | :--- | :--- |
| `/api/2.0/fs/files{file_path}` | `PUT` / `GET` / `HEAD` / `DELETE` | Uploads (raw octet-stream body, **up to 5 GiB**, query param `?overwrite=true`), downloads, checks metadata in response headers (`HEAD`), or deletes a file. Not JSON-RPC — no JSON wrapper around file bytes. |
| `/api/2.0/fs/directories{directory_path}` | `PUT` / `GET` / `HEAD` / `DELETE` | Idempotent directory creation (`PUT`, returns `409` if path is a file), paginated listing (`GET`, max 1,000 entries/page via `next_page_token`), and deletion. **Trap:** `DELETE` fails on non-empty directories — delete contents recursively first. |

### 6. SQL Statement Execution API (`/api/2.0/sql/statements/...`)

| Endpoint | HTTP | Key Params / Payload Fields | What It Does & Exam Traps |
| :--- | :--- | :--- | :--- |
| `/api/2.0/sql/statements` | `POST` | `warehouse_id`, `statement`, `catalog`, `schema`, `wait_timeout`, `on_wait_timeout`, `disposition`, `format`, `parameters` | **`[ERROR]`** *(size/format mismatch)* — Defaults: `wait_timeout="10s"` (`"0s"` async, `"5s"`–`"50s"` hybrid), `on_wait_timeout="CONTINUE"` (`"CANCEL"` aborts warehouse!), `disposition="INLINE"` (**25 MiB cap**, **`JSON_ARRAY` only!**), `format="JSON_ARRAY"`. **`EXTERNAL_LINKS`** (up to **100 GiB**) is **required** for `ARROW_STREAM` or `CSV` — pairing them with `INLINE` throws `[ERROR]`! |
| `/api/2.0/sql/statements/{statement_id}` | `GET` | `statement_id` | Polls async execution status (`PENDING`, `RUNNING`, `SUCCEEDED`, `FAILED`) and fetches result chunks. |
| `/api/2.0/sql/statements/{statement_id}/cancel` | `POST` | `statement_id` | Cancels an in-flight SQL statement. |

> [!info]- Deep Dive: SQL Statement Execution API Modes (Hybrid `10s` Wait vs. Async `0s` + `INLINE` vs. `EXTERNAL_LINKS`)
> - **Hybrid (`wait_timeout="10s"` default) vs. Async (`"0s"`):** Short queries return rows immediately in one HTTP call. Long queries hit `wait_timeout` and, under default `on_wait_timeout="CONTINUE"`, keep running on the warehouse while returning `statement_id` for polling (switch to `"CANCEL"` only if callers abandon timed-out queries).
> - **`INLINE` (25 MiB) vs. `EXTERNAL_LINKS` (100 GiB):** Default `INLINE` embeds `JSON_ARRAY` rows inside the JSON response body (fails past **25 MiB**). Use `EXTERNAL_LINKS` for large exports or whenever requesting **`ARROW_STREAM`** / **`CSV`** — the API returns short-lived pre-signed cloud URLs so clients download chunks straight from storage.

### 7. Workspace API (`/api/2.0/workspace/...`)

- `POST /api/2.0/workspace/import` & `GET /api/2.0/workspace/export` — imports/exports notebooks or files (`format`: `SOURCE`, `DBC`, `JUPYTER`, `AUTO`; content is base64-encoded). **Exam trap:** Only copies code — does not deploy jobs, pipelines, or environment overrides like Declarative Automation Bundles.
- `GET /api/2.0/workspace/list` & `GET /api/2.0/workspace/get-status` — inspects directories, notebooks, and Git folders (`object_type == "REPO"`).

---

> [!note]- Tier 3: Curveballs (Governance, Security & Compute APIs)
> | API Group | Base Path | Key Exam Use Cases |
> | :--- | :--- | :--- |
> | **Unity Catalog API** | `/api/2.1/unity-catalog/...` | Programmatic metadata & governance over `/catalogs`, `/schemas`, `/tables`, `/volumes`, `/connections` (Lakehouse Federation), `/shares` & `/recipients` (OpenSharing), and `/permissions/{securable_type}/{full_name}` (`PATCH` grants). |
> | **Workspace Permissions API** | `/api/2.0/permissions/{object_type}/{object_id}` | Manages ACLs on workspace objects (`jobs`, `pipelines`, `sql/warehouses`, `clusters`). `PATCH` adds/updates grants; `PUT` replaces the entire ACL list. |
> | **Secrets API** | `/api/2.0/secrets/...` | `scopes/create`, `put`, `acls/put` for workspace secret scopes (recall that UC Python UDFs on `environment_version = '6'` use **Unity Catalog secrets**, not workspace secret scopes). |
> | **Clusters & SQL Warehouses** | `/api/2.0/clusters/...` & `/api/2.0/sql/warehouses/...` | Inspecting classic cluster events (`/clusters/events`), starting/stopping SQL warehouses, or listing valid Databricks Runtime version strings (`/clusters/spark-versions`). |
> | **Account SCIM API** | `/api/2.0/accounts/{account_id}/scim/v2/...` | Provisioning account-level `Users`, `Groups`, and `ServicePrincipals` (required for Unity Catalog grants, since workspace-local groups cannot be used in UC). |

---

> [!example]- 5 High-Yield REST API Contrasts & CI/CD Polling Pattern
> 1. **HTTP Method Trap (`POST` vs. `PATCH` vs. `PUT`):** Jobs API is RPC-style (`jobs/update`, `jobs/reset`, `jobs/delete`, `jobs/runs/repair` are all **`POST`**). Newer RESTful APIs follow strict HTTP verbs (`PATCH` partial, `PUT` replace/upload, `DELETE` remove).
> 2. **`jobs/runs/get-output` vs. `jobs/runs/export`:** `get-output` returns structured exit payloads (`dbutils.notebook.exit()`) and error tracebacks for a **single task `run_id`** (5 MB / 60-day limit). `export` downloads rendered notebook code/dashboard views (`views_to_export`).
> 3. **`jobs/update` vs. `jobs/reset`:** `update` patches only provided fields; `reset` replaces the entire job specification and erases omitted fields.
> 4. **Polling Loop Pattern in CI/CD:** Authenticate via OAuth M2M → `POST /api/2.2/jobs/run-now` (capture `run_id`) → poll `GET /api/2.2/jobs/runs/get?run_id=...` with backoff until `life_cycle_state` is `TERMINATED` → inspect `result_state` (`SUCCESS` vs. `FAILED`) → on failure, fetch each failed task's `run_id` and call `GET /api/2.2/jobs/runs/get-output`.
> 5. **Raw REST vs. SDK/CLI/Bundles:** For reproducible multi-environment deployment of jobs and pipelines, prefer **Declarative Automation Bundles** over hand-rolled `curl` calling `POST /api/2.2/jobs/create`; reserve direct REST calls for custom external orchestrators (like Airflow or webhooks) or lightweight API-only integrations.

> [!example]- Databricks Python SDK (`WorkspaceClient`): Trigger, Wait, Inspect Output, Repair & Paginate Events
> ```python
> from datetime import timedelta
> from databricks.sdk import WorkspaceClient
> from databricks.sdk.service.jobs import RunResultState
>
> # Auth resolved automatically: explicit args -> env vars (OAuth M2M recommended!) -> ~/.databrickscfg -> notebook default
> w = WorkspaceClient()                                # use AccountClient(account_id="...") for account-level SCIM/metastores
>
> # 1. Trigger a job & WAIT for terminal state (run_now() alone returns an async Wait object!)
> run = w.jobs.run_now(
>     job_id=123456,
>     idempotency_token="daily-orders-2026-12-19",      # default: None; prevents duplicate runs on network retry (<=64 chars)
>     job_parameters={"batch_date": "2026-12-19"},     # pushes down & overrides matching key-value task defaults
> ).result(timeout=timedelta(minutes=30))              # default timeout: 20m; blocks until TERMINATED; SDK auto-retries 429 & 5xx!
>
> # 2. Inspect individual FAILED task output & repair only failed tasks (saves cost vs full rerun!)
> if run.state.result_state != RunResultState.SUCCESS:
>     for task in (run.tasks or []):
>         if task.state.result_state == RunResultState.FAILED:
>             # MUST pass child task.run_id (NOT parent run.run_id); capped at 5 MB / 60 days
>             out = w.jobs.get_run_output(run_id=task.run_id)
>             print(task.task_key, out.error)
>     repaired = w.jobs.repair_run(
>         run_id=run.run_id,
>         rerun_all_failed_tasks=True,                 # or rerun_tasks=["task_a", "task_b"]
>         latest_repair_id=run.repair_history[-1].id if run.repair_history else None,
>     ).result(timeout=timedelta(minutes=30))
>
> # 3. Auto-paginating generator over pipeline event logs (handles next_page_token & empty intermediate pages!)
> for event in w.pipelines.list_pipeline_events(
>     pipeline_id="abcd-1234-...",
>     filter="level = 'ERROR'",                        # server-side filter reduces payload size
>     order_by=["timestamp desc"],
> ):
>     print(event.timestamp, event.event_type, event.message)
> ```

> [!question]- Spot the Bug / Quick Self-Check
> 1. A pagination loop stops as soon as a page returns `[]` (empty array), even though `next_page_token` is still present. Why does it miss records?
> 2. A script migrates from Jobs API 2.1 to 2.2 and checks `resp["has_more"]` on `jobs/list`, then assumes `jobs/list?expand_tasks=true` returns all 150 tasks of a job. List both bugs.
> 3. A REST client calls `DELETE /api/2.2/jobs/delete` and `PATCH /api/2.0/fs/files/Volumes/cat/sch/vol/f.csv` wrapped in JSON. Why do both fail?
> 4. A client uses `POST /api/2.0/sql/statements` with `disposition: INLINE` expecting a 100 MiB query result. What should it use instead?
> 5. A Python SDK script runs `run = w.jobs.run_now(job_id=10)` and immediately calls `w.jobs.get_run_output(run_id=run.run_id)` on a multi-task job without waiting. List both bugs.
>
> > [!success]- Reveal Fixes
> > 1. Keep paging **even if an intermediate page returns zero results** — stop **only** when `next_page_token` is omitted or empty.
> > 2. Jobs API 2.2 removed root-level `has_more` (check `next_page_token` instead). Even with `expand_tasks=true`, `jobs/list` stops at 100 tasks per job — paginate with `jobs/get?page_token=...`.
> > 3. Jobs API `delete` uses **`POST`**, not `DELETE`. Files API uploads use **`PUT`** with a raw `octet-stream` body (up to 5 GiB), not JSON-RPC.
> > 4. `disposition: INLINE` caps results at **25 MiB** — switch to **`EXTERNAL_LINKS`** for larger result sets.
> > 5. **(1) `[SILENT BUG]`** — `w.jobs.run_now()` returns an async **`Wait`** object; call **`.result(timeout=...)`** (or `w.jobs.run_now_and_wait(...)`). **(2) `[ERROR]`** — `get_run_output` requires the individual **task** `run_id` (not the parent multi-task `run.run_id`; 5 MB / 60-day limit). Also note for Alerts v2: set `empty_result_state` explicitly (`OK` / `TRIGGERED`, never unset or deprecated `UNKNOWN`).

## Sources

1. [Databricks REST API Overview & Best Practices](https://docs.databricks.com/gcp/en/dev-tools/rest-api)
2. [Jobs API 2.1 to 2.2 Updates](https://docs.databricks.com/aws/en/reference/jobs-api-2-2-updates)
3. [Jobs REST API Reference](https://docs.databricks.com/api/jobs/v2/job)
4. [Files REST API Reference](https://docs.databricks.com/api/files/v2/file)
