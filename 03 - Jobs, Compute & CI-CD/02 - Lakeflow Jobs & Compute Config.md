---
exam_sections: [1, 8]
priority: 1
status: complete
tags: [databricks, de-pro, lakeflow-jobs, serverless, compute, dependencies, triggers]
---

# Lakeflow Jobs & Compute Config

## Universal Rules (Memorize First)

1. **Serverless Is the Exam Default:** Declare Python dependencies via `environments` (`environment_version`, `dependencies`) or `project_environment: /Workspace/.../pyproject.toml` — never classic `libraries:`, cluster-scoped init scripts, `CACHE TABLE`, or VM node sizing on Serverless.
2. **`max_retries: 0` Does NOT Stop Serverless Auto-Retries:** Transient serverless infrastructure failures trigger automatic retries independent of `max_retries: 0`. For non-idempotent tasks (payment APIs, webhooks, external side effects), explicitly set **`disable_auto_optimization: true`**.
3. **Dependency Hygiene & Wheel ABIs:** Store custom `.whl` files in **Unity Catalog Volumes** (`/Volumes/...`, never deprecated DBFS root). Pre-build Linux **`manylinux`** wheels matching the Serverless Python minor version (e.g., `py312`). Never put `%pip install` inside Lakeflow Pipeline `.py` source files.
4. **Control Flow Traps:** Merging two `If/else` branches requires **`run_if: AT_LEAST_ONE_SUCCESS`** (default `ALL_SUCCESS` skips the merge task). Reading task values emitted inside a `For each` loop requires **`taskKey="<nested_task_name>"`**, never the wrapper key.
5. **Event-Driven Triggers Beat Polling Crons:** Use `file_arrival` (UC Volume/External Location) or `table_update` (`ANY_UPDATED` / `ALL_UPDATED`) with **`min_time_between_triggers_seconds`** (min `60`s) and **`wait_after_last_change_seconds`** (min `60`s) to dampen bursts at minimal idle cost.

---

## Tier 1: Must Know

### Decision Matrix A: Serverless vs. Classic Compute Configuration

| Capability | Serverless Compute *(Exam Default)* | Classic Compute (Job / All-Purpose) |
| :--- | :--- | :--- |
| **Dependency management** | `environments` spec (`environment_version`, `dependencies`) or `project_environment: /Workspace/.../pyproject.toml` | Cluster-scoped libraries, init scripts, or notebook `%pip install` |
| **OS-level packages (`apt-get`) / init scripts** | **`[ERROR]` Unsupported** (no init scripts or root shell) | Supported (add to metastore allowlist on Standard/shared UC clusters) |
| **Memory-intensive notebooks** | Enable **High-memory mode** on notebook task | Resize driver/worker VM instance types |
| **Cost vs. startup latency** | `performance_target: STANDARD` (cheaper, 4–6 min startup) vs. `PERFORMANCE_OPTIMIZED` (fast startup) | Instance pools, autoscaling, spot instances |
| **Preventing silent infra retries** | **`disable_auto_optimization: true`** (independent of `max_retries: 0`) | Controlled via task `max_retries` |
| **Caching** | Automatic disk cache + Remote QRC (`CACHE TABLE` is **`[ERROR]`**; `CACHE SELECT` ignored) | NVMe automatic disk cache + JVM Spark memory cache |

### Decision Matrix B: Lakeflow Job Triggers Picker

| Trigger Type | Fires When | Throttling / Dampening Controls | Best Exam Use Case |
| :--- | :--- | :--- | :--- |
| **`file_arrival`** | New files land at a UC Volume / External Location `url` | `min_time_between_triggers_seconds` (min `60`s), `wait_after_last_change_seconds` (min `60`s) | Event-driven batch ingest when files arrive unpredictably |
| **`table_update`** | Specified UC table(s) change (`ANY_UPDATED` / `ALL_UPDATED`) | `min_time_between_triggers_seconds` (min `60`s), `wait_after_last_change_seconds` (min `60`s) | Downstream Silver/Gold job decoupled from upstream pipeline schedule |
| **`schedule` (Quartz cron / `periodic`)** | Fixed calendar or interval | N/A | Predictable SLA windows (daily midnight, hourly) |
| **`continuous`** | Immediately after prior run finishes (always-on loop) | N/A | Ultra-low-latency streaming jobs (preferred over legacy built-in LDP continuous mode) |

### Core Exam Traps

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Serverless Auto-Retries** | Non-idempotent task (webhook/payment) with `max_retries: 0` runs twice | Set **`disable_auto_optimization: true`** on the task | **`[SILENT BUG]`** — Transient serverless infra failures auto-retry independently of `max_retries: 0`. |
| **Serverless `libraries:` & Wheel Cache** | Passing classic `libraries:` block, or redeploying modified `.whl` with unchanged version | Use `environments` + `environment_key`; enable `dynamic_version: true` in DABs or bump `pyproject.toml` | **`[ERROR]` / `[SILENT BUG]`** — Serverless ignores classic `libraries:` and may execute a cached older wheel if version string matches. |
| **`project_environment` YAML Rules** | Relative path or combining `project_environment` with `environment_version`/`dependencies` | Absolute `/Workspace/.../pyproject.toml` path; **omit** `environment_version` and `dependencies` from YAML | **`[ERROR]`** — Define version & dependencies inside `pyproject.toml` only when using `project_environment`. |
| **Wheel ABI & Dependency Conflicts** | `ENVIRONMENT_SETUP_ERROR` from macOS/Windows C-extension wheel, Python version mismatch (`py310` vs `py312`), or transitive PyPI clash | Build Linux **`manylinux2014_x86_64`** / **`manylinux_2_17_aarch64`** wheels matching Serverless Python version; pin versions; stage offline deps in UC Volume & use `--no-index --find-links=/Volumes/...` | **`[ERROR]`** — Setup fails *before* Spark starts. OS-level libraries (`apt-get`, Tesseract, etc.) require Classic compute (or external API endpoint). |
| **`%pip install` in LDP `.py` Files** | Installing packages inside Lakeflow Pipeline `.py` files | Declare libraries in pipeline **Environment settings** or bundle YAML | **`[ERROR]`** — Pipeline `.py` files are parsed to construct a DAG; inline `%pip` is unsupported. |
| **Control Flow Traps** | `If/else` merge task skipped, `For each` wrapper key used, or missing `debugValue` | Merge task: **`run_if: AT_LEAST_ONE_SUCCESS`**; loop output: **`taskKey="<nested_task_name>"`**; interactive dev: pass `debugValue=...` | **`[SILENT BUG]`** (merge task skipped under default `ALL_SUCCESS`). **`[ERROR]`** (wrapper key lookup fails; missing `debugValue` crashes interactive notebook runs). |
| **Job Repair vs. Full Rerun** | Re-running an entire 15-task job after task #14 fails | Use `jobs repair-run` (`--rerun-all-failed-tasks` or `--rerun-tasks`) with optional `job_parameters` overrides | **`[SUBOPTIMAL: Cost + Latency]`** — Full rerun re-executes already-succeeded tasks. Pass `latest_repair_id` on sequential API repairs. |

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **`run_if` Semantics** | Choosing the wrong dependency condition for cleanup, alerting, or branch joins | `ALL_SUCCESS` *(default)* · `AT_LEAST_ONE_SUCCESS` *(If/else merge)* · `NONE_FAILED` *(allows skipped upstream)* · `ALL_DONE` *(cleanup/notify always)* · `AT_LEAST_ONE_FAILED` / `ALL_FAILED` *(error handler)* | **`[SILENT BUG]`** — Using `ALL_SUCCESS` on a cleanup or alert task skips it whenever an upstream task fails! |
| **Parameter Precedence & Dynamic Refs** | Expecting a task-level default parameter to win over a job-level parameter of the same name | Know hierarchy: **Job parameters push down and override task parameters of same name**; use `{{job.id}}`, `{{job.run_id}}`, `{{job.start_time.iso_date}}`, `{{tasks.<k>.values.<v>}}`, `{{input}}` | **`[SILENT BUG]`** — Identical parameter keys are overwritten by job-level values / run-time overrides. |
| **Trigger Throttling Nuance** | Burst of 500 files uploaded over 3 minutes triggering 500 job runs | Set `wait_after_last_change_seconds: 120` *(quiet-period buffer)* + `min_time_between_triggers_seconds: 300` *(cooldown)* | **`[SUBOPTIMAL: Cost]`** — Both parameters have a **minimum of `60` seconds**. `file_arrival` requires a UC External Location or Volume URL. |
| **Queueing vs. `jobs submit`** | Overlapping runs queued in Jobs API 2.2, or using `jobs submit` in prod | `queue.enabled` defaults to **`true`** in Jobs API 2.2 (explicitly set `false` to disable); use saved jobs (`create` + `run-now`) for retries & auto-opt | **`[ERROR]` / `[SUBOPTIMAL]`** — `jobs submit` is ephemeral (not saved, no retries, **no serverless auto-optimization**). See [[03 - Databricks CLI]] and [[04 - Databricks REST API & SDK]]. |

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **`For each` Nesting & Concurrency** | Nesting another `If/else` or `For each` inside a `For each` task, or overwhelming downstream DB | Set `concurrency` on `For each` to cap parallel iterations; keep nested task simple (notebook/SQL/wheel) | **`[ERROR]`** — Nested `For each` or `If/else` inside `For each` is disallowed. |
> | **`taskValues` Size Limit** | Passing a large JSON list / DataFrame dump via `dbutils.jobs.taskValues.set()` | Pass a UC Volume / Delta table path instead (keep values tiny) | **`[ERROR]`** — Task values are capped at **48 KiB** JSON-serializable payloads. |
> | **Standard UC Classic Allowlist** | Init script or JAR blocked on a Standard (shared) UC Classic cluster | Grant `MANAGE ALLOWLIST` on metastore and register paths/coordinates | See [[01 - Access Control & Permission Inheritance]]. |
> | **Serverless Budget Policies** | Tracking Serverless spend per team/department in billing system tables | Attach `budget_policy_id` on job/pipeline/compute configs | Propagates tags to `system.billing.usage` (see [[01 - System Tables]]). |

---

> [!example]- Complete Serverless Lakeflow Job YAML (`environments`, Triggers, Control Flow, `disable_auto_optimization`)
> ```yaml
> # resources/jobs.yml (referenced by databricks.yml include:)
> resources:
>   jobs:
>     orders_orchestrator:
>       name: "orders_orchestrator"
>       queue:
>         enabled: true                                # default: true in Jobs API 2.2; set false to reject overlapping runs
>       max_concurrent_runs: 1                         # default: 1; limits parallel active runs of this job
>       budget_policy_id: "${var.budget_policy_id}"    # attributes Serverless DBUs in system.billing.usage
>       trigger:
>         pause_status: UNPAUSED                       # options: PAUSED | UNPAUSED (dev mode forces PAUSED by default)
>         file_arrival:                                # alternative: table_update (table_names, condition: ANY_UPDATED|ALL_UPDATED)
>           url: "/Volumes/${var.catalog}/raw/landing/orders/"  # must be UC Volume or External Location URL
>           min_time_between_triggers_seconds: 300     # cooldown after trigger fires; minimum: 60s
>           wait_after_last_change_seconds: 120        # waits for quiet period after last file arrives; minimum: 60s
>
>       environments:
>         - environment_key: py_env                    # referenced by tasks[].environment_key (NEVER use classic libraries: on Serverless!)
>           spec:
>             environment_version: "2"                 # OMIT both environment_version & dependencies if using project_environment!
>             dependencies:
>               - ../dist/*.whl                        # built automatically by DABs artifacts; keep dynamic_version: true!
>               - "pandas==2.2.3"                      # pin versions to avoid transitive resolution clashes
>
>       tasks:
>         - task_key: discover_regions
>           environment_key: py_env
>           notebook_task:
>             notebook_path: ../src/discover.py
>
>         - task_key: check_has_regions
>           depends_on:
>             - task_key: discover_regions
>           condition_task:
>             op: GREATER_THAN                         # options: EQUAL_TO | NOT_EQUAL | GREATER_THAN | LESS_THAN | ...
>             left: "{{tasks.discover_regions.values.region_count}}"
>             right: "0"
>
>         - task_key: process_each_region
>           depends_on:
>             - task_key: check_has_regions
>               outcome: "true"                        # branch value: "true" | "false"
>           for_each_task:
>             inputs: "{{tasks.discover_regions.values.regions}}"  # JSON array passed from upstream taskValues
>             concurrency: 3                           # caps parallel loop iterations (protects downstream systems)
>             task:
>               task_key: process_region_nested        # DOWNSTREAM taskValues.get MUST reference THIS nested key!
>               environment_key: py_env
>               notebook_task:
>                 notebook_path: ../src/process_region.py
>                 base_parameters:
>                   region: "{{input}}"                # current loop element injected automatically
>
>         - task_key: skip_notice
>           depends_on:
>             - task_key: check_has_regions
>               outcome: "false"
>           notebook_task:
>             notebook_path: ../src/log_skip.py
>
>         - task_key: send_webhook_summary
>           depends_on:
>             - task_key: process_each_region
>             - task_key: skip_notice
>           run_if: AT_LEAST_ONE_SUCCESS               # default: ALL_SUCCESS (would SKIP every run after If/else!)
>           disable_auto_optimization: true            # CRITICAL for non-idempotent tasks: stops transient Serverless infra retries!
>           max_retries: 0                             # alone is NOT enough on Serverless without disable_auto_optimization: true!
>           performance_target: STANDARD               # options: STANDARD (cheaper, slower start) | PERFORMANCE_OPTIMIZED (fast start)
>           environment_key: py_env
>           notebook_task:
>             notebook_path: ../src/notify.py
> ```

> [!example]- Task Values, Offline `manylinux` Wheel Staging & `jobs repair-run`
> ```python
> # Upstream task (discover_regions): max 48 KiB JSON-serializable payload!
> dbutils.jobs.taskValues.set(key="regions", value=["us", "eu", "apac"])
> dbutils.jobs.taskValues.set(key="region_count", value=3)
>
> # Inside nested task (process_region_nested)
> dbutils.jobs.taskValues.set(key="rows_written", value=1200)
>
> # Downstream task AFTER For each: MUST pass NESTED task key, NOT "process_each_region"!
> all_counts = dbutils.jobs.taskValues.get(
>     taskKey="process_region_nested",                 # returns list across loop iterations
>     key="rows_written",
>     debugValue=[0],                                  # prevents [ERROR] during interactive notebook runs
> )
> ```
>
> ```bash
> # Fix C-extension / transitive PyPI dependency conflict on Serverless by staging manylinux wheels in UC Volume
> pip download my-pkg==1.2.0 \
>   --only-binary=:all: \                              # refuse source tarballs needing unavailable OS compilers
>   --platform manylinux2014_x86_64 \                  # match Serverless Linux ABI (or manylinux_2_17_aarch64)
>   --python-version 3.12 \                            # match Serverless Python minor version!
>   -d /Volumes/prod/ops/wheels/my_pkg/
>
> # Install offline from UC Volume without hitting conflicting PyPI versions:
> # (Classic/notebook check; in Serverless/LDP declare /Volumes/.../*.whl paths directly in Environment spec)
> # %pip install --no-index --find-links=/Volumes/prod/ops/wheels/my_pkg/ my-pkg==1.2.0
>
> # Remediate a failed multi-task run WITHOUT re-running succeeded upstream tasks
> databricks jobs repair-run 987654321 \
>   --rerun-all-failed-tasks \                         # or --rerun-tasks task_a,task_b
>   --json '{"job_parameters": {"batch_date": "2026-12-19"}}'  # optional parameter override
> ```

> [!question]- Spot the Bug / Quick Self-Check (Multi-Topic Scenarios)
> 1. **Serverless Non-Idempotent Task:** A webhook-sending Serverless task sets `max_retries: 0` and uses a classic `libraries:` block referencing a wheel uploaded to `dbfs:/FileStore/libs/notify.whl`. List **all three** issues.
> 2. **`project_environment` Conflict:** A job YAML sets `project_environment: ./pyproject.toml` AND also lists `environment_version: "2"` and `dependencies: ["requests"]` under `spec:`. Why does deployment fail?
> 3. **macOS Wheel + `%pip` in LDP:** An engineer builds a C-extension `.whl` on an Apple Silicon Mac (`macosx_arm64`, Python 3.10) and installs it with `%pip install` inside a Lakeflow Pipeline `.py` file. List **all three** errors.
> 4. **If/Else + For Each Combo:** A downstream task depends on both branches of an `If/else` task (default `run_if`) and calls `dbutils.jobs.taskValues.get(taskKey="loop_wrapper", key="count")` without `debugValue`. What happens in batch and interactively?
> 5. **Bursty File Arrival + Full Rerun:** 300 vendor JSON files arrive over 2 minutes into a UC Volume, triggering a job with no throttling, and task #9 of 10 fails transiently. What are the two most cost-efficient fixes?
>
> > [!success]- Reveal Fixes
> > 1. **(1) `[SILENT BUG]`** — `max_retries: 0` does **not** disable transient Serverless infra retries; add **`disable_auto_optimization: true`**. **(2) `[ERROR]`** — Serverless ignores classic `libraries:` (use `environments` + `environment_key`). **(3) `[SUBOPTIMAL / Deprecated]`** — Store wheels in a **Unity Catalog Volume** (`/Volumes/...`), never deprecated `dbfs:/FileStore/`.
> > 2. **`[ERROR]` (both):** `project_environment` requires an **absolute `/Workspace/.../pyproject.toml` path**, AND you must **omit** `environment_version` and `dependencies` from the YAML spec (define them inside `pyproject.toml`).
> > 3. **`[ERROR]` (all three):** (1) Wrong platform/ABI (`macosx_arm64` → build Linux **`manylinux`** wheel). (2) Python minor version mismatch (`3.10` → match Serverless Python version, e.g., `3.12`). (3) **`%pip install` is unsupported inside LDP `.py` files** (declare libraries in pipeline Environment settings or bundle YAML).
> > 4. **`[SILENT BUG]`** — Default `run_if: ALL_SUCCESS` skips the merge task on every run (set `AT_LEAST_ONE_SUCCESS`). **`[ERROR]`** — Reading loop output must use `taskKey="<nested_task_name>"` (never the `For each` wrapper). **`[ERROR]`** — Interactive runs fail without `debugValue=...`.
> > 5. **(1)** Configure a `file_arrival` trigger with **`wait_after_last_change_seconds: 120`** (waits for quiet period) and **`min_time_between_triggers_seconds: 300`** (cooldown; both min `60`s). **(2)** Run **`databricks jobs repair-run <run_id> --rerun-all-failed-tasks`** (with parameter overrides if needed) instead of re-running tasks 1–8.

## Sources

1. [Triggers in Lakeflow Jobs (`file_arrival`, `table_update`)](https://docs.databricks.com/aws/en/jobs/triggers)
2. [Serverless compute & environments for Jobs](https://docs.databricks.com/aws/en/jobs/run-serverless-jobs)
3. [Troubleshoot serverless dependency installation](https://docs.databricks.com/aws/en/compute/serverless/dependencies)
4. Internal links: [[01 - Declarative Automation Bundles & CI-CD]] · [[03 - Databricks CLI]] · [[04 - Databricks REST API & SDK]] · [[01 - Access Control & Permission Inheritance]] · [[01 - System Tables]]
