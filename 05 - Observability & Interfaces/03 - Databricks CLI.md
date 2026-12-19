---
exam_sections: [1, 4, 8]
priority: 2
status: complete
tags: [databricks, de-pro, cli, dabs, automation]
---

# Databricks CLI

## Universal Rules (Memorize First)

1. **Auth Standard:** Use **OAuth U2M (`databricks auth login`)** for local interactive dev and **OAuth M2M (service principal)** for CI/CD. Pass `-o json` in scripts to parse `job_id`/`run_id`.
2. **`bundle validate` ≠ `bundle plan` ≠ `bundle deploy` ≠ `bundle run`:** `validate` is local YAML only; `plan` previews remote diffs; `deploy` uploads/updates resources (**does not execute**); `run <key>` runs by **YAML resource key** (not display name).
3. **`bundle deploy` Safety Flags:** **`--force`** overrides content/branch validations; **`--force-lock`** breaks a crashed deployment lock only — never swap them.
4. **Jobs CLI Contrasts:** `jobs update` = **partial patch**; `jobs reset` = **full overwrite** (omitted fields wiped); `jobs submit` = ephemeral run (no retries, no serverless auto-opt); `jobs get-run-output` takes the **task** `run_id` (5 MB / 60 days).
5. **Modern CLI Paths:** Use **`databricks fs`** for Unity Catalog Volumes (`dbfs:/Volumes/...`), replacing the legacy Python `dbfs` CLI.

---

## Tier 1: Must Know

### 1. Global & Authentication Flags (Appear Across Almost Every CLI Question)

| Command / Flag | What It Does | Exam Notes & Common Options |
| :--- | :--- | :--- |
| `databricks auth login` | Interactive OAuth (U2M) login to a workspace or account | `--host`, `--profile` / `-p`, `--configure-serverless` (for Databricks Connect). Use **U2M** for local dev and **M2M OAuth (service principal)** for CI/CD. |
| `databricks auth profiles` | Lists configured profiles in `~/.databrickscfg` and validity | Useful for verifying which profile is active before running commands. |
| `databricks current-user me` | Prints the authenticated user or service principal identity | Quick verification step in CI/CD troubleshooting. |
| `-p` / `--profile <name>` | Selects a profile from `~/.databrickscfg` | **`[SILENT BUG]`** *(ignored inside bundle)* — Inside a bundle folder, bundle commands use `databricks.yml` auth by default; pass `-p` *without* `-t` to override auth. |
| `-o` / `--output <fmt>` | Sets CLI output format (`text` or `json`) | `json` is standard in CI/CD scripts to parse IDs (`run_id`, `job_id`). |
| `--json <payload\|@file>` | Passes a raw JSON request body to REST-backed commands | Used heavily with `jobs create`, `jobs repair-run`, `pipelines create`, etc. |
| `-h` / `--help` | Prints usage for any command group or subcommand | `databricks <group> <cmd> -h`. |

### 2. Declarative Automation Bundles (`databricks bundle ...`) — *Highest Frequency*

| Command | Optional Parameters | What It Does & Exam Nuances |
| :--- | :--- | :--- |
| `databricks bundle init [template]` | `--output-dir`, `--config-file` | Scaffolds a new bundle project (`databricks.yml`, `resources/`, `src/`) from a default or custom template. |
| `databricks bundle validate` | `-t` / `--target <env>`, `--var "<k>=<v>"`, `-o json` | **`[SILENT BUG]`** *(misses remote drift/SQL errors)* — Checks YAML syntax, expands `${...}` substitutions, and catches invalid keys. **Read-only:** never deploys, never compares against remote workspace state, and never runs code. |
| `databricks bundle plan` | `-t` / `--target <env>`, `-o json` | Previews exact create/update/delete actions against the remote workspace without applying changes (like `terraform plan`). |
| `databricks bundle summary` | `-t` / `--target <env>` | Prints the resolved bundle identity, expanded config, and deep links to deployed workspace resources. |
| `databricks bundle deploy` | `-t` / `--target <env>`, `--var "<k>=<v>"`, `--auto-approve`, `--force`, `--force-lock`, `--fail-on-active-runs`, `--select <res>`, `--cluster-id <id>`, `--plan <file>` | **`[SILENT BUG]`** *(remote delete)* — Uploads code/wheels and creates/updates resources in the target workspace (**does not run** jobs or pipelines). Removing a resource from YAML and redeploying deletes it remotely. |
| `databricks bundle run <key>` | `-t` / `--target <env>`, `--params <k>=<v>`, `--only <task1,task2>`, `--no-wait`, `--refresh-all`, `--full-refresh-all`, `--validate-only` | **`[ERROR]`** *(if given display name instead of YAML resource key)* — Triggers an already-deployed job or pipeline (**waits by default**; pass `--no-wait` to detach). Pipeline-specific flags: `--validate-only` (graph check), `--refresh-all`, `--full-refresh-all`. |
| `databricks bundle destroy` | `-t` / `--target <env>`, `--auto-approve`, `--force-lock` | **`[SILENT BUG]`** *(permanent deletion if wrong target)* — Deletes all deployed jobs, pipelines, and uploaded bundle files for that target (ideal for tearing down ephemeral CI/CD PR targets). |
| `databricks bundle generate <type>` | `--existing-id <id>`, `--existing-job-id`, `--existing-pipeline-id`, `--bind`, `--resource`, `--force`, `--watch` | **`[SILENT BUG]`** — Exports an existing UI-created `job`, `pipeline`, `dashboard`, `app`, or `genie-space` into bundle YAML. Without `--bind`, the next deploy creates a **duplicate** resource. |
| `databricks bundle deployment bind <key> <id>` | `-t` / `--target <env>`, `--auto-approve`, `--force-lock` | Links a bundle YAML resource to an existing remote resource (numeric job ID, pipeline UUID, or `catalog.schema` path) so future deploys update it in place without rebuilding. |
| `databricks bundle deployment unbind <key>` | `-t` / `--target <env>`, `--force-lock` | Detaches a remote resource from bundle state so future deploys stop managing (or deleting) it. |
| `databricks bundle sync` | `-t` / `--target <env>`, `--watch` | Rapidly syncs local file changes to the workspace during dev iteration without a full deploy. |

> [!warning] Critical `bundle deploy` Flag Distinction (Frequent Exam Trap)
> - **`--force`** overrides content/safety validations (deploying from a non-configured `git.branch` or overwriting a remotely edited dashboard).
> - **`--force-lock`** breaks a stale deployment lock left behind by a crashed deploy — **`[ERROR]`** never use it to bypass Git branch checks or allow concurrent deploys.
> - **`--auto-approve`** skips interactive confirmation prompts in non-interactive CI/CD pipelines.
> - **`--fail-on-active-runs`** aborts deployment if any job/pipeline in the bundle is currently running.
> - **`--select`** deploys only specified resource(s) and upstream dependencies — **`[SUBOPTIMAL: Risk]`** dev workspaces only, never production.

### 3. Lakeflow Jobs (`databricks jobs ...`)

| Command | Optional Parameters | What It Does & Exam Nuances |
| :--- | :--- | :--- |
| `databricks jobs run-now <job_id>` | `--json`, `--job-parameters`, `--no-wait` | Triggers an existing saved job immediately (**waits by default**; pass `--no-wait` to detach) and returns its `run_id`. |
| `databricks jobs repair-run <run_id>` | `--rerun-all-failed-tasks`, `--rerun-tasks`, `--json` (with parameter overrides) | **`[SUBOPTIMAL: Cost]`** if skipped — Re-runs only failed/specified tasks and their downstream dependents inside the **original run** without re-executing succeeded upstream tasks. |
| `databricks jobs list-runs` | `--job-id`, `--active-only`, `--completed-only`, `--limit` | Lists job runs in descending order by start time to find failed `run_id`s. |
| `databricks jobs get-run <run_id>` | `--include-history`, `--page-token` | Fetches run status, task states, repair history, and parameters (paginates arrays > 100 items). |
| `databricks jobs get-run-output <run_id>` | *(takes single task `run_id`)* | **`[ERROR]`** if given parent job `run_id` — Retrieves notebook return values (`dbutils.notebook.exit()`) and error tracebacks (5 MB cap; runs auto-expire after **60 days**). |
| `databricks jobs create` | `--json @job.json` | Registers a new saved Lakeflow Job definition. |
| `databricks jobs update <job_id>` | `--json @patch.json` | **Partially updates** specific settings on an existing job. |
| `databricks jobs reset` | `--json @full.json` | **`[SILENT BUG]` / Data Loss** — **Overwrites ALL settings** of an existing job (omitting a field wipes it out; use `update` for partial edits). |
| `databricks jobs submit` | `--json @run.json`, `--no-wait` | **`[SUBOPTIMAL: Prod]`** — Triggers a **one-time ephemeral run** without saving a job. Does not show up as a saved job, does not retry on failure, and **cannot use serverless compute auto-optimization**. |
| `databricks jobs cancel-run` / `cancel-all-runs` | `<run_id>` / `--job-id` | Cancels one active run or all active runs of a job asynchronously. |
| `databricks jobs list` / `get` / `delete` | `<job_id>`, `--name`, `--limit` | Standard CRUD inspection and cleanup of saved jobs. |

### 4. Lakeflow Pipelines (`databricks pipelines ...`)

| Command | Optional Parameters | What It Does & Exam Nuances |
| :--- | :--- | :--- |
| `databricks pipelines start-update <pipeline_id>` | `--full-refresh`, `--validate-only`, `--json` | **`[ERROR]`** if an update is already active — Starts a new pipeline update. |
| `databricks pipelines stop <pipeline_id>` | `-t` / `--target` (for bundle-managed pipelines) | Stops an active pipeline update. |
| `databricks pipelines list-pipeline-events <pipeline_id>` | `--filter`, `--max-results`, `--order-by` | Queries pipeline event log entries (errors, `flow_progress` data quality metrics) programmatically. |
| `databricks pipelines get` / `list-pipelines` / `get-update` / `list-updates` | `<pipeline_id>`, `<update_id>`, `--filter` | Inspects pipeline configuration, current state, and historical update statuses. |
| `databricks pipelines create` / `update` / `delete` | `--json @pipeline.json`, `<pipeline_id>` | Creates, modifies, or removes a Lakeflow Pipeline directly via API. |
| `databricks pipelines clone <pipeline_id>` | `--json` | Clones a legacy Hive Metastore pipeline into a new **Unity Catalog** pipeline and starts an update. |
| `databricks pipelines logs` / `deploy` / `apply-environment` / `generate` | `[KEY]`, `-t` / `--target`, `--existing-pipeline-dir` | Bundle-integrated pipeline workflow commands (require `databricks.yml` in the project root) for viewing update logs, syncing environments, or scaffolding pipeline YAML. |

> [!info]- Deep Dive: CLI Auth Precedence & Blocking vs. Non-Blocking Execution in CI/CD
> - **Credential Resolution Order:** Explicit CLI flags (`--host`, `-p`) → env vars (`DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`/`SECRET`, `DATABRICKS_TOKEN`) → `databricks.yml` target auth (inside bundle folders!) → `~/.databrickscfg` `DEFAULT` profile.
> - **Blocking Defaults:** Both `databricks bundle run` and `databricks jobs run-now` **block until terminal state** by default and exit non-zero on job failure — pass **`--no-wait`** when you only want to trigger and exit. Conversely, `databricks bundle deploy` **never runs** any job or pipeline.

---

## Tier 2: Should Know

### 5. Databricks Git Folders (`databricks repos ...`)

| Command | Optional Parameters | What It Does & Exam Nuances |
| :--- | :--- | :--- |
| `databricks repos update <repo_id>` | `--branch <name>`, `--tag <name>` | **`[SILENT BUG]`** — Pulls the latest commit for a branch or tag into a production Git folder during GitHub Actions / Azure DevOps CI/CD. Only syncs code/notebooks (does **not** deploy jobs or pipelines) and overwrites uncommitted workspace edits. |
| `databricks repos create` / `get` / `list` / `delete` | `--url`, `--provider`, `--path`, `--path-prefix` | Manages Git folder checkouts programmatically. |

### 6. Storage & Unity Catalog Volumes (`databricks fs ...`)

| Command | Optional Parameters | What It Does & Exam Nuances |
| :--- | :--- | :--- |
| `databricks fs cp <src> <dst>` | `--recursive` / `-r`, `--overwrite` | Uploads or downloads files (such as Python `.whl` files or sample data) to/from Unity Catalog Volumes (`dbfs:/Volumes/<catalog>/<schema>/<volume>/...`) or cloud paths. *(Modern CLI `databricks fs` replaces legacy Python CLI `dbfs`.)* |
| `databricks fs ls` / `mkdir` / `rm` / `cat` | `--recursive` / `-r`, `<path>` | Lists, creates directories, inspects, or deletes files in Volumes/DBFS. |

### 7. Workspace Files & Notebooks (`databricks workspace ...`)

| Command | Optional Parameters | What It Does & Exam Nuances |
| :--- | :--- | :--- |
| `databricks workspace import` / `import-dir` | `--file`, `--format` (`SOURCE`, `DBC`, `JUPYTER`, `AUTO`), `--language` (`PYTHON`, `SQL`, `SCALA`, `R`), `--overwrite` | **`[SUBOPTIMAL: No IaC]`** — Uploads notebooks or workspace files directly. Copying notebooks via `workspace import` alone does not manage job/pipeline definitions or environment overrides — prefer Declarative Automation Bundles. |
| `databricks workspace export` / `export-dir` | `--file`, `--format`, `--overwrite` | Downloads notebooks/directories from the workspace. |
| `databricks workspace list` / `mkdirs` / `delete` / `get-status` | `--recursive` / `-r` | Manages workspace folder structure and checks object metadata. |

### 8. Alerts & System Tables (`databricks alerts-v2 ...`, `databricks system-schemas ...`)

| Command | Optional Parameters | What It Does & Exam Nuances |
| :--- | :--- | :--- |
| `databricks alerts-v2 create-alert` / `update-alert` / `list-alerts` / `get-alert` / `delete-alert` | `--json`, `<id>` | Automates updated Lakehouse SQL alerts (thresholds, schedules, notification destinations) via CLI. |
| `databricks system-schemas enable` / `disable` / `list` | `<metastore_id> <schema_name>` | **`[ERROR]`** *(if unenabled)* — Enables Unity Catalog system table schemas (`billing`, `compute`, `access`, `lakeflow`) on a metastore (Account/Metastore Admin required). |

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> - **`[SILENT BUG]` Profile override inside a bundle directory:** Inside a bundle folder, `bundle` commands use `databricks.yml` auth by default — pass `-p <profile>` *without* `-t` to override auth.
> - **`[SUBOPTIMAL: Risk]` `--select` scope:** `databricks bundle deploy --select <res>` deploys only specified resources and upstream dependencies — **dev workspaces only**, never production.
> - **`[SUBOPTIMAL: Latency]` `bundle sync --watch`:** Syncs local file changes rapidly during dev iteration without running a full deploy.

> [!example]- Core CLI Recipes (Auth, DABs CI/CD, Job Repair & UC Volumes)
> ```bash
> # 1. Local interactive OAuth U2M login (use OAuth M2M Service Principal env vars in CI/CD!)
> databricks auth login --host https://<workspace-url> --profile dev
> databricks current-user me -p dev -o json              # -o options: text (default) | json
>
> # 2. Declarative Automation Bundle lifecycle (validate != plan != deploy != run)
> databricks bundle validate -t prod                     # local YAML syntax & variable check ONLY (read-only)
> databricks bundle plan -t prod                         # previews remote create/update/delete diffs
> databricks bundle deploy -t prod --auto-approve --fail-on-active-runs
> databricks bundle run orders_job -t prod --only transform_task  # YAML resource key (NOT display name); waits by default (--no-wait to detach)
>
> # 3. Repair only failed tasks & override parameters (avoids full rerun cost)
> databricks jobs repair-run <run_id> --rerun-all-failed-tasks --json '{"job_parameters":{"batch_date":"2026-12-19"}}'
> databricks jobs get-run-output <task_run_id>           # MUST pass child TASK run_id (5 MB / 60-day cap)
>
> # 4. Upload a wheel to a Unity Catalog Volume (replaces legacy dbfs CLI)
> databricks fs cp ./dist/pkg-1.0.0-py3-none-any.whl dbfs:/Volumes/prod/ops/wheels/ --overwrite  # default: fails [ERROR] if dest exists
> ```

> [!question]- Spot the Bug / Quick Self-Check
> 1. A CI pipeline passes `--force-lock` to deploy from a non-configured `git.branch` and uses `--select job_a` in **prod**. List both errors.
> 2. An engineer runs `databricks bundle generate job --existing-job-id 42` without `--bind` and deploys. What happens?
> 3. An engineer runs `databricks jobs reset --json '{"job_id": 10, "new_settings": {"name": "renamed"}}'` just to rename a job. What breaks?
> 4. Calling `databricks jobs get-run-output <parent_job_run_id>` fails on a multi-task job. Why?
> 5. A script calls `databricks jobs submit` in production expecting automatic retries and serverless auto-optimization. What actually happens?
>
> > [!success]- Reveal Fixes
> > 1. **`[ERROR]` / `[SUBOPTIMAL: Risk]`** — `--force-lock` only breaks stale deployment locks — use **`--force`** for branch/content overrides. **`--select`** is for dev workspaces only, never prod.
> > 2. **`[SILENT BUG]`** — The next deploy creates a **duplicate** job. Pass `--bind` (or run `databricks bundle deployment bind <key> 42`).
> > 3. **`[SILENT BUG]` / Data Loss** — `jobs reset` **overwrites ALL settings** — omitting `tasks`/`schedule` wipes them out. Use `jobs update` for partial patches.
> > 4. **`[ERROR]`** — `jobs get-run-output` requires the **individual task `run_id`**, not the parent multi-task job `run_id` (also capped at 5 MB / 60 days).
> > 5. **`[SUBOPTIMAL: Prod]`** — `jobs submit` triggers a one-time ephemeral run — it is not saved, does **not** retry, and **cannot use serverless auto-optimization**.

## Sources

- DABs project structure & packaging: [[01 - Declarative Automation Bundles & CI-CD]]
- REST API counterparts: [[04 - Databricks REST API & SDK]]
