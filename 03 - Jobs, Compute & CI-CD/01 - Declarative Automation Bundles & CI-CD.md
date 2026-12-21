---
exam_sections: [1, 8]
priority: 1
status: complete
tags: [databricks, de-pro, dabs, ci-cd, git-folders, python-project]
---

# Declarative Automation Bundles & CI-CD

## Universal Rules (Memorize First)

1. **Declarative `databricks.yml` Is the CI/CD Standard:** Package code, notebooks, and resource definitions (`jobs`, `pipelines`, `schemas`) inside `databricks.yml` + modular `resources/*.yml` for reproducible `dev` / `staging` / `prod` deployments — never rely on `workspace import` or `repos update` alone for deploying jobs/pipelines.
2. **Bundle Identity = `workspace.root_path`:** Default is `~/.bundle/${bundle.name}/${bundle.target}`. Two teams sharing a workspace and service principal with identical `bundle.name` and target will overwrite each other's state unless they use unique names or explicit `workspace.root_path`s.
3. **`validate` ≠ `plan` ≠ `deploy` ≠ `run`:** `bundle validate` checks **local YAML only**; `bundle plan` checks **remote workspace diffs**; `bundle deploy` builds wheels, uploads files & updates resources (**does not execute**); `bundle run <key>` triggers by **YAML resource key** (`--validate-only` checks the pipeline DAG).
4. **Stop Serverless Wheel Caching Automatically:** Set **`dynamic_version: true`** under `artifacts.<name>` (or bump the version manually in `pyproject.toml`) so Serverless never runs a stale cached `.whl`.
5. **Git Folders (`repos`) Sync Code Only & Wipe Uncommitted Edits:** `databricks repos update` / `PATCH /api/2.0/repos/{id}` does **not** deploy jobs or pipelines and **permanently destroys uncommitted workspace changes without warning**.

---

## Tier 1: Must Know

### Decision Matrix A: Code Packaging Picker

| Pattern | When to Use | Key Mechanism | Exam Trade-Off / Trap |
| :--- | :--- | :--- | :--- |
| **Python Wheel (`artifacts: type: whl`)** | Modular Python packages, shared logic across jobs/pipelines/UDFs, strict CI/CD releases | `databricks bundle deploy` builds `dist/*.whl` automatically; attach via job `environments` & run with `python_wheel_task` (`named_parameters` arrive via **`sys.argv` / `argparse`**, never kwargs or `dbutils.widgets`!) | Set `dynamic_version: true` to avoid stale Serverless wheel cache; best for unit testing with `pytest` |
| **Plain Script (`spark_python_task`)** | Standalone glue scripts without cross-project reuse | Points directly to `../src/main.py`; accepts flat positional string `parameters` | No package versioning or entry-point reuse |
| **Pipeline `utilities/` Folder** | Helper modules used **only** by one Lakeflow Pipeline | Pipeline `root_path` is auto-added to `sys.path` (`from utilities import cleaning`); excluded from DAG source scanning | **`[SUBOPTIMAL: Over-engineering]`** if packaged as a wheel for a single pipeline |
| **Git Folder Notebook Source** | Collaborative SQL/Python notebooks tied to branch/tag reviews | Repo checked out in workspace; jobs reference notebook path | Does **not** manage job/pipeline YAML or environment overrides |

### Decision Matrix B: Deployment Mechanism Picker

| Mechanism | Deploys Code/Notebooks? | Deploys Jobs/Pipelines/Schemas? | Multi-Env Overrides? | Best Exam Use Case |
| :--- | :--- | :--- | :--- | :--- |
| **Declarative Automation Bundles** *(Exam Default)* | Yes (syncs files + builds `.whl`) | **Yes** (declarative YAML state) | **Yes** (`targets`, `variables`, `lookup`) | Production CI/CD across `dev` / `staging` / `prod` |
| **Databricks Git Folders (`repos update`)** | **Yes** (pulls Git branch/tag) | No | No | Syncing notebook code into a workspace Git folder (note: destroys uncommitted edits!) |
| **`workspace import`** | Yes (copies files) | No | No | One-off notebook upload; **`[SUBOPTIMAL]`** for CI/CD |
| **Raw Jobs REST API (`curl`)** | No | Imperative only (no drift diff) | Manual scripting | Custom external orchestrators (Airflow/webhooks), not multi-env IaC |

### Bundle Target Modes Comparison

| Aspect | `mode: development` | `mode: production` |
| :--- | :--- | :--- |
| **Resource names** | Prefixed with `[dev <user>]` | Unprefixed canonical names |
| **Schedules / triggers** | Paused by default (override one job via `schedule.pause_status: UNPAUSED`) | Active / unpaused |
| **Pipelines** | Forces `development: true` | **`[ERROR]`** *(validation)* if any pipeline explicitly sets `development: true` |
| **Cluster override (`--cluster-id`)** | Allowed (rapid testing on an existing interactive cluster) | **`[ERROR]`** *(rejected)* — prod must use its declared compute |
| **Execution identity (`run_as`)** | Developer identity | Service principal (`service_principal_name`) |
| **`--select` flag** | Allowed (partial deploy for fast iteration) | **Never use in prod** (`[SUBOPTIMAL]` / drift risk) |

### Core Exam Traps

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Bundle Identity Collision** | Two teams share a workspace + SP with default `workspace.root_path` and identical `bundle.name` & target | Set unique `bundle.name` or explicit `workspace.root_path` (e.g., `/Shared/.bundle/${bundle.name}/${bundle.target}`) | **`[SILENT BUG]`** — Second team's deploy collides with and overwrites/deletes the first team's managed resources! |
| **Serverless Wheel Caching** | Redeploying edited `src/` wheel code without changing version | Set **`dynamic_version: true`** under `artifacts.<name>` (or bump version in `pyproject.toml`) | **`[SILENT BUG]`** — Serverless may execute the cached older `.whl` if the version string matches the prior deploy. |
| **Adopting Existing UI Resources** | Running `bundle generate` without `--bind`, or deleting a resource from YAML | `databricks bundle generate job --existing-job-id <id> --bind` (or `bundle deployment bind <key> <id>`); run `bundle deployment unbind <key>` **before** removing it from YAML | **`[SILENT BUG]`** *(duplicate / deleted resource)* — Without `--bind`, the next `deploy` creates a **duplicate** resource. Removing a bound resource from YAML + `deploy` **deletes it remotely**. **`[ERROR]`** *(bind fails)* — Mismatched resource type/ID passed to `deployment bind`. |
| **Bundle Deploy Flags** | Using `--force-lock` for Git branch restrictions, or expecting `validate` to diff remote state | `--force-lock` = stale lock ONLY; `--force` = branch/content overrides; `--fail-on-active-runs` = abort if jobs running; `plan` = remote diff | **`[ERROR]`** *(deploy aborted)* — Local branch ≠ `git.branch` without `--force`; passing `--force-lock` instead of `--force` still fails the branch check; `--fail-on-active-runs` while a managed job/pipeline runs. **`[SILENT BUG]`** *(false confidence)* — `validate` checks **local YAML & variables only**: it never detects remote drift (`bundle plan`) or broken pipeline SQL (`bundle run <pipe> --validate-only`). |
| **Git Folders (`repos`) Traps** | Pulling via `PATCH /api/2.0/repos/{id}` with uncommitted UI edits, passing `branch` + `tag`, or toggling `sparse_checkout` later | Commit before pulling; pass **either** `branch` **or** `tag` (mutually exclusive); enable `sparse_checkout` **at creation time only** | **`[SILENT BUG]`** *(data loss)* — `repos update` permanently wipes uncommitted workspace changes without warning, and only syncs code (never deploys jobs/pipelines). Passing `tag` enters detached `HEAD`. **`[ERROR]`** *(API rejects)* — `branch` + `tag` together, or toggling `sparse_checkout` after creation. |

> [!info]- Deep Dive: How DABs Remote State Reconciliation, `bind`/`unbind` & Wheel `dynamic_version` Work Under the Hood
> - **Remote State Lives in the Workspace:** `bundle deploy` stores a Terraform-backed deployment state file plus a deployment **lock** under `<workspace.root_path>/state` in the target workspace. Every deploy diffs YAML against *that* state: resources present in state but missing from YAML are **destroyed**. This is why two repos sharing the same `bundle.name` + target + SP (same default `root_path`) reconcile away each other's jobs, and why a CI runner killed mid-deploy leaves a lock that only `--force-lock` clears.
> - **`bind` / `unbind`:** `bind` writes an existing remote resource ID into state so the next deploy **updates** it in place instead of creating a duplicate. `unbind` removes the ID from state so later YAML removal stops deleting the live resource.
> - **`dynamic_version: true`:** During `bundle deploy`, the CLI patches the wheel's version metadata with a build timestamp (e.g., `0.1.0+20261219174512`). Serverless environments cache resolved virtualenvs by wheel name + version, so a new version string forces a reinstall instead of silently reusing stale cached code.

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **`Variable Precedence & lookup:`** | Hardcoding workspace IDs, stale CI `BUNDLE_VAR_*`, or `deploy` vs. `run` `--var` mismatch | First match wins: **`--var` CLI > `BUNDLE_VAR_<name>` env > `.databricks/bundle/<target>/variable-overrides.json` > `targets.<env>.variables` > `variables.<name>.default` / `lookup:`** (`type: complex` for objects; inspect via `bundle validate -o json`) | **`[SILENT BUG]`** — Leftover `BUNDLE_VAR_*` beats YAML/JSON, and `--var` passed at `deploy` must also be passed at `run`. **`[ERROR]`** — `type: complex` with scalar `default`, or `lookup:` matching **0 or >1** workspace objects with that display name. |
| **Resource, Join-Key & Preset Precedence** | Expecting target overrides to wipe whole tasks/clusters, or `presets.trigger_pause_status: UNPAUSED` to unpause `mode: development` | **`[dev --cluster-id]` > `targets.<env>.resources` / `artifacts` / `run_as` > top-level `resources` / `artifacts` > `targets.<env>.presets` > `mode` defaults**; lists deep-merge via **`task_key`** (tasks), **`job_cluster_key`** (job clusters), and **`label`** (pipeline clusters) | **`[SILENT BUG]`** *(2 preset exceptions)* — Under `mode: development`, `presets.trigger_pause_status` is **always forced to `PAUSED`** (unpause per-job via `schedule.pause_status: UNPAUSED` or omit `mode: development`), and explicit `artifacts.<name>.dynamic_version` overrides `presets.artifacts_dynamic_version`. **`[ERROR]`** — `--cluster-id` in `mode: production`, or `group_name` on top/target `run_as` (only resource `run_as` supports `group_name`, which must be an **account group** — never workspace-local or built-in `admins`/`users`/`account users` — and requires membership or `Assume`; UC pipeline output tables are owned by that group; if deployer ≠ `run_as`, only jobs & pipelines are supported). |
| **`permissions:` & `IS_OWNER` Rules** | Expecting resource `permissions:` to wipe *other* principals, downgrading a job in target YAML, or assigning `IS_OWNER` to a group / at top level | Resolved **per principal**: **distinct principals combine**; for the **same principal**, resource-level beats top/target-level (*even if lower*); **same-tier** entries (`resources` + `targets.<env>.resources`, or top + target `permissions`) combine to **HIGHEST** level. Top/target allow **only `CAN_VIEW`, `CAN_RUN`, `CAN_MANAGE`**; grant groups `CAN_MANAGE` instead of `IS_OWNER`. | **`[SILENT BUG]`** — A target **can raise** a same-tier permission **but cannot lower it**, and every `bundle deploy` wipes manual UI ACL edits not declared in YAML. **`[ERROR]`** — `IS_OWNER` / `CAN_MANAGE_RUN` / `CAN_EDIT` at top/target level (resource-level only); Jobs/Pipelines allow **at most 1 `IS_OWNER`** (`user_name` or `service_principal_name` only — **`group_name` cannot be `IS_OWNER`**, unlike UC securables where account-group ownership is standard). |
| **Ephemeral PR Environments** | Leaving test jobs/pipelines behind after every pull request | Deploy isolated PR target (`--target pr`), run tests, then `databricks bundle destroy -t pr --auto-approve` on PR close | **`[SUBOPTIMAL: Cost / Clutter]`** — `destroy` removes all deployed jobs, pipelines, and uploaded bundle files for that target. |
| **CI/CD Authentication** | Storing a human user's Personal Access Token (PAT) in GitHub Actions / Azure DevOps secrets | Authenticate CI/CD via **OAuth M2M (Service Principal)** (`DATABRICKS_CLIENT_ID` + `DATABRICKS_CLIENT_SECRET`) + `run_as` SP | **`[SUBOPTIMAL: Security]`** — PATs expire, tie prod automation to a person, and risk privilege over-scoping. |
| **Git Repo Hygiene** | Committing large datasets or built `.whl` binaries into Databricks Git Folders | Store wheels/data in **Unity Catalog Volumes** (`/Volumes/...`); ignore build outputs in `.gitignore` / `.databricksignore` | **`[SUBOPTIMAL: Latency / Limit]`** — Bloating Git folders slows checkouts and can hit workspace repo file/size limits. |
| **Git Branch Protection** | Deploying `prod` target from a developer feature branch | Set `git.branch: main` on bundle root (blocks deploys from non-`main` branches unless `--force` is passed) | **`[SILENT BUG]`** if omitted — accidental unreviewed code deployed to production. |

> [!info]- Deep Dive: How DABs Deep-Merges Keyed Lists & Resolves Per-Principal Permissions
> - **Keyed-List Joins vs. Scalar Overrides:** Overriding `num_workers: 1` under `targets.dev.resources.jobs.<job>.job_clusters` with a matching `job_cluster_key` (or `task_key` on tasks / `label` on pipeline clusters) inherits `spark_version` and `node_type_id` from top-level `resources` instead of wiping the cluster definition.
> - **Per-Principal Permission Example:** If top-level `permissions` grants `analysts: CAN_VIEW` + `ops: CAN_MANAGE`, `resources.jobs.etl.permissions` sets `ops: CAN_MANAGE_RUN`, and `targets.prod.resources.jobs.etl.permissions` sets `ops: CAN_VIEW`, deployed `etl` grants **`analysts: CAN_VIEW`** (distinct principal combined) and **`ops: CAN_MANAGE_RUN`** (resource lowered top-level `CAN_MANAGE`, while same-tier target `CAN_VIEW` could not lower `CAN_MANAGE_RUN`).
> - **`mode: development` Trigger Lock:** Because `mode: development` pins `presets.trigger_pause_status` to `PAUSED`, testing an active schedule in dev requires setting `schedule.pause_status: UNPAUSED` (or `trigger.pause_status: UNPAUSED`) directly on that job resource, or omitting `mode: development` and configuring `presets:` standalone.

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **`bundle sync --watch`** | Running full `bundle deploy` on every single-line notebook edit during dev | Use `databricks bundle sync -t dev --watch` | **`[SUBOPTIMAL: Latency]`** — Full deploy reconciles every resource; `sync --watch` only pushes changed files (no resource updates). |
> | **Modular `include:` & Templates** | Monolithic 1,000-line `databricks.yml` vs. team-shared templates | Use `include: ["resources/*.yml"]` and `databricks bundle init <custom-template>` | **`[SUBOPTIMAL: Maintainability]`** — Keeps job/pipeline definitions modular and enforces org-wide project standards. |
> | **`bundle summary`** | Checking resolved variables and deep links after variable expansion | `databricks bundle summary -t prod` | **`[SILENT BUG]`** *(if skipped)* — Prints resolved bundle identity, expanded config, and direct UI links to deployed resources. |

---

> [!example]- Complete Production `databricks.yml` & Modular `resources/jobs.yml`
> ```text
> project_root/
> ├── databricks.yml            # Core manifest: bundle, include, variables, artifacts, git, targets
> ├── pyproject.toml            # Package metadata, dependencies, [project.scripts] entry points
> ├── resources/
> │   ├── jobs.yml              # Modular Lakeflow Job definitions
> │   └── pipelines.yml         # Modular Lakeflow Pipeline definitions
> ├── src/
> │   ├── my_pkg/               # Shared Python package (built into .whl via artifacts)
> │   └── my_pipeline/
> │       ├── transformations/  # SDP definitions (@dp.table, @dp.materialized_view)
> │       └── utilities/        # Pipeline-only helpers (auto-importable via root_path; skipped in DAG scan)
> └── tests/                    # pytest unit & integration tests
> ```
>
> ```yaml
> # databricks.yml
> bundle:
>   name: retail_etl                                 # unique bundle identifier (part of default workspace.root_path!)
>
> include:
>   - resources/*.yml                                # glob pattern loading modular job/pipeline YAML files
>
> git:
>   origin_url: https://github.com/org/retail-etl.git
>   branch: main                                     # blocks prod deploy from other branches unless --force is passed
>
> variables:
>   catalog:
>     description: Target Unity Catalog name
>     default: dev_retail                            # overridden by target.variables < variable-overrides.json < BUNDLE_VAR_catalog < --var catalog=...
>   warehouse_id:
>     lookup:
>       warehouse: "Shared Analytics Warehouse"      # dynamically resolves workspace-specific ID by display name!
>
> artifacts:
>   retail_pkg:
>     type: whl                                      # options: whl | jar; builds dist/*.whl on deploy
>     build: python -m build --wheel                 # optional custom build command
>     dynamic_version: true                          # default: false; appends timestamp so Serverless NEVER runs stale cached wheel!
>
> targets:
>   dev:
>     default: true                                  # default: false; exactly one target may be true (used when -t is omitted)
>     mode: development                              # prefixes [dev <user>], pauses schedules/triggers, dev pipeline mode, allows --cluster-id
>     presets:                                       # overrides mode defaults (exceptions: dev trigger_pause_status & artifacts.dynamic_version)
>       trigger_pause_status: PAUSED                 # ALWAYS PAUSED when mode: development; override per-job via schedule.pause_status: UNPAUSED
>       jobs_max_concurrent_runs: 4                  # dev mode default: 4
>     workspace:
>       host: https://adb-dev.cloud.databricks.com
>     variables:
>       catalog: dev_retail
>
>   prod:
>     mode: production                               # canonical names, active schedules, prod pipeline mode
>     workspace:
>       host: https://adb-prod.cloud.databricks.com
>       root_path: /Shared/.bundle/${bundle.name}/${bundle.target}  # default: ~/.bundle/${bundle.name}/${bundle.target} (state + lock live here!)
>     run_as:
>       service_principal_name: 12345678-abcd-efgh-ijkl-9876543210ab  # prod execution identity (NEVER a personal user!)
>     permissions:                                   # distinct principals combine; resource beats top/target per principal; same-tier target raises only (UI ACLs wiped!)
>       - level: CAN_VIEW                            # Job ACLs: CAN_VIEW | CAN_MANAGE_RUN | CAN_MANAGE · Pipeline ACLs: CAN_VIEW | CAN_RUN | CAN_EDIT | CAN_MANAGE
>         group_name: data_analysts
>     variables:
>       catalog: prod_retail
> ```
>
> **Wheel Entry Point (`pyproject.toml` + `argparse` Trap for `python_wheel_task`):**
> ```toml
> # pyproject.toml — maps entry_point: run_etl -> src/retail_pkg/main.py:main
> [project.scripts]
> run_etl = "retail_pkg.main:main"
> ```
> ```python
> # src/retail_pkg/main.py
> # TRAP: python_wheel_task passes named_parameters via sys.argv (--key=value),
> # NEVER as Python function kwargs (def main(batch_date): -> TypeError!) and NEVER dbutils.widgets.get()!
> import argparse
>
> def main():
>     parser = argparse.ArgumentParser()
>     parser.add_argument("--batch_date", required=True)
>     args = parser.parse_args()
>     print(f"Running ETL for {args.batch_date}")
> ```

> [!example]- CI/CD Flow: OAuth M2M + Bundle Deploy vs. Git Folder Sync
> ```bash
> # Authenticate CI/CD using OAuth M2M (prefer over personal PAT!)
> export DATABRICKS_HOST="https://adb-prod.cloud.databricks.com"
> export DATABRICKS_CLIENT_ID="$SP_CLIENT_ID"
> export DATABRICKS_CLIENT_SECRET="$SP_CLIENT_SECRET"
>
> # 1. Run local unit tests before touching the workspace
> pytest tests/unit
>
> # 2. Core DABs sequence (see [[03 - Databricks CLI]] for full flag reference)
> databricks bundle validate -t prod                       # local YAML syntax & variable expansion check ONLY (read-only)
> databricks bundle plan -t prod                           # previews remote create/update/delete diff (like terraform plan)
> databricks bundle deploy -t prod \
>   --auto-approve \                                       # skip interactive prompt in non-interactive CI/CD
>   --fail-on-active-runs                                  # abort if any managed job/pipeline is currently running
> databricks bundle run retail_pipeline -t prod --validate-only  # validates pipeline Python/SQL DAG without writing data
>
> # Alternative (code-only workspaces without DABs): sync a Git folder (DESTROYS uncommitted edits!)
> databricks repos update 123456789 --branch main          # mutually exclusive with --tag (which creates detached HEAD)
> ```

> [!question]- Spot the Bug / Quick Self-Check (Multi-Topic Scenarios)
> 1. **Shared SP State Collision:** Two engineering teams deploy separate repos to the same workspace under the same Service Principal. Both leave `workspace.root_path` at default and name their bundle `analytics_etl`. On Team B's deploy to `prod`, Team A's jobs disappear. Why?
> 2. **Wheel Cache + Validation Blind Spot:** An engineer edits a function in `src/my_pkg/clean.py` (keeping `version = "0.1.0"` and omitting `dynamic_version: true`), runs `bundle validate -t prod` (passes!), then `bundle deploy -t prod`. Why does the Serverless job still run the old logic — and why didn't `validate` catch a broken pipeline SQL query?
> 3. **Adopting UI Job + Branch Flag Confusion:** A developer exports an existing prod job with `databricks bundle generate job --existing-job-id 77` (no `--bind`), then deploys from a feature branch using `--force-lock`. List **both** failures.
> 4. **Git Folder Sync Trap:** A CI pipeline calls `PATCH /api/2.0/repos/99` with `{"branch": "main", "tag": "v2.1"}` to update a prod Git folder where an analyst left hotfix edits uncommitted, then tries to toggle `sparse_checkout: true` via a follow-up `PATCH`. List **all three** consequences.
> 5. **Packaging Trade-Off:** Team A builds a wheel + `pyproject.toml` CI pipeline solely for a 30-line helper function used by *one* Lakeflow Pipeline. Team B deploys `prod` jobs using a departed engineer's personal PAT via `workspace import`. What should each switch to?
> 6. **Triple Override Trap:** On a CI deploy to `prod`, (a) `targets.prod.variables.catalog` is `prod_retail`, `.databricks/bundle/prod/variable-overrides.json` has `staging_retail`, and `BUNDLE_VAR_catalog=dev_retail` is set in the runner; (b) `dev` sets `mode: development` with `presets.trigger_pause_status: UNPAUSED` expecting all dev triggers to run; (c) `resources.jobs.etl.permissions` grants `ops: CAN_MANAGE_RUN` and `targets.prod.resources.jobs.etl.permissions` sets `ops: CAN_VIEW`. What actually happens in **each** case?
>
> > [!success]- Reveal Fixes
> > 1. **`[SILENT BUG]` / Resource Deletion:** Default `workspace.root_path` is `~/.bundle/${bundle.name}/${bundle.target}`. Identical `bundle.name` + target + SP shares one state directory, so Team B's deploy reconciles away Team A's resources. Fix: unique `bundle.name` or explicit `workspace.root_path`.
> > 2. **`[SILENT BUG]`** — Without `dynamic_version: true` or bumping `pyproject.toml`, Serverless can reuse the cached older `.whl`. And `bundle validate` checks **local YAML syntax & variables only** — run `bundle plan` for remote diffs and `bundle run <pipe> --validate-only` for pipeline DAG checks.
> > 3. **(1) `[SILENT BUG]`** — Omitting `--bind` causes the next `deploy` to create a **duplicate** job instead of adopting job `77`. **(2) `[ERROR]`** — `--force-lock` only breaks a crashed deployment lock; use **`--force`** to override `git.branch` validation checks.
> > 4. **(1) `[ERROR]`** — `branch` and `tag` are mutually exclusive (`tag` enters detached `HEAD`). **(2) `[SILENT BUG]` / Data Loss** — Updating a Git folder permanently destroys uncommitted workspace edits without warning. **(3) `[ERROR]`** — `sparse_checkout` can only be configured at **creation time** (`POST /api/2.0/repos`).
> > 5. Team A should put single-pipeline helpers in the pipeline's **`utilities/` folder** (auto-imported via `root_path`, excluded from DAG scanning; **`[SUBOPTIMAL]`** to wrap in a wheel). Team B should switch to **Declarative Automation Bundles** with **OAuth M2M (Service Principal)** auth and `run_as` SP.
> > 6. **(a) `[SILENT BUG]` (`dev_retail` wins):** Variable precedence is `--var > BUNDLE_VAR_<name> > variable-overrides.json > targets.<env>.variables > default`. **(b) Still `PAUSED`:** Under `mode: development`, `presets.trigger_pause_status` is **always forced to `PAUSED`** — unpause per-job with `schedule.pause_status: UNPAUSED` or omit `mode: development`. **(c) `ops` keeps `CAN_MANAGE_RUN`:** Same-tier resource permissions (`resources` + `targets.<env>.resources`) **combine to the highest level** — a target can raise a permission, never lower it.

## Sources

1. [What are Declarative Automation Bundles? | Databricks](https://docs.databricks.com/aws/en/dev-tools/bundles/)
2. [Bundle configuration reference (`databricks.yml`)](https://docs.databricks.com/aws/en/dev-tools/bundles/settings)
3. [Bundle artifacts (`whl`, `dynamic_version`)](https://docs.databricks.com/aws/en/dev-tools/bundles/settings#artifacts)
4. [Substitutions and variables in Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/variables)
5. [Override with target settings](https://docs.databricks.com/aws/en/dev-tools/bundles/overrides)
6. [Set permissions for resources in Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/permissions)
7. Internal links: [[03 - Databricks CLI]] · [[02 - Lakeflow Jobs & Compute Config]] · [[04 - Databricks REST API & SDK]]
