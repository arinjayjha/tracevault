# Runbook

Operating TraceVault's automation: the scheduled workflows, the Dagster definitions behind them,
and what to do when something stops.

## Workflows

| Workflow | Trigger | What it does |
| :--- | :--- | :--- |
| `ci.yml` | every push to `main` and every PR | ruff + sqlfluff, mypy, pytest (Lite), the end-to-end run (gateway → 200 traces over HTTP → `commit-once` → loader → `dbt build` → export → reconcile), `next build`, Playwright against the static output |
| `full-mode-integration.yml` | nightly 03:17 UTC + manual | `make up` (Docker stack), `make test-full`, `make nuke` |
| `daily-refresh.yml` | daily 05:40 UTC + manual | Dagster Lite refresh over the 30 complete UTC days ending yesterday → reconcile → build + Playwright → Vercel production deploy (opt-in, below) |
|  | monthly, 1st at 06:00 UTC | keep-alive: re-enables `daily-refresh.yml` through the API |

Run one by hand: `gh workflow run daily-refresh.yml` (add `-f deploy=false` to refresh and test
without deploying), then `gh run watch`.

## Turning on the daily deploy

The daily refresh never touches the live site until both of these exist:

1. A Vercel token, stored as the repository secret `VERCEL_TOKEN`: create it under
   Vercel → Account Settings → Tokens (scope: the team that owns the `tracevault` project), then
   `gh secret set VERCEL_TOKEN`.
2. The repository variable `DAILY_DEPLOY=true`: `gh variable set DAILY_DEPLOY --body true`.

The org and project ids are not secret; they are in the workflow. To stop deploying without
touching the schedule: `gh variable set DAILY_DEPLOY --body false`.

Each deployed run builds the site with that day's data, runs the Playwright smoke test against
the static output first, deploys only if it passes (`vercel build --prod` →
`vercel deploy --prebuilt --prod`), then runs the same smoke test against the production URL.
The export is uploaded as the `gold-export` artifact (kept 7 days) whether or not it deploys.

## ⚠️ Scheduled workflows stop after 60 days without activity

GitHub disables `schedule` triggers in a **public** repository when the repository has had no
activity for 60 days. A disabled workflow simply stops running; nothing fails, so nobody is told.

- Prevention: the `keep-alive` job of `daily-refresh.yml` runs on the 1st of each month and calls
  `PUT /repos/{repo}/actions/workflows/daily-refresh.yml/enable` with the job's token
  (`actions: write`). That keeps the workflow enabled without adding commits.
- Check: `gh workflow list --all`. A workflow shown as `disabled_inactivity` was switched off.
- Fix: `gh workflow enable daily-refresh.yml` (and `full-mode-integration.yml`), then
  `gh workflow run daily-refresh.yml` to catch up. History is regenerated deterministically on
  every run (ADR-005), so a missed day leaves no gap after the next run.

## Dagster

`tracevault_pipeline.definitions` builds a different asset graph per `TRACEVAULT_MODE`:

- **Lite**: `bronze_migrations` → `simulated_landing` (one day at a time, `TRACEVAULT_SIM_DAYS`,
  default 30) → `bronze_commit` (`commit-drain`) → `bronze_mirror` → dbt assets →
  `ops_pipeline_runs` → `gold_export`. Job `refresh`; schedule `daily_refresh` (05:00 UTC).
- **Full**: `bronze_raw_spans` is an observable source (data version = the Iceberg snapshot id);
  the committer *service* owns every write. `bronze_mirror` → dbt assets → `ops_pipeline_runs`
  → `gold_export` (job `refresh`, schedule `hourly_refresh`) and `iceberg_maintenance` (job
  `maintenance`, schedule `daily_maintenance`). Dagster never runs `commit-once` here.

Schedules are defined **stopped**: GitHub Actions is the scheduler for the public demo. To use
Dagster's own scheduler, run `make orchestrate` (`dagster dev`, UI on :3000) and switch the
schedules on in the UI.

| Command | What it does |
| :--- | :--- |
| `make refresh` | `dagster asset materialize --select '*gold_export'` in the current mode |
| `make demo-data` | `clean-data` → `refresh` → `reconcile` (what `daily-refresh.yml` runs) |
| `make orchestrate` | Dagster UI with this mode's graph (`DAGSTER_HOME` = `.data/dagster`) |
| `uv run tracevault-pipeline run [--days N]` | the same steps without Dagster (CI's end-to-end run) |
| `uv run tracevault-pipeline export` / `reconcile` | export Gold, or check a simulated run against its labels |

Every run writes per-stage timings and row counts to `ops.pipeline_stages` and one roll-up row
to `ops.pipeline_runs`, which is exported as `pipeline_runs.<hash>.parquet` for the Pipeline
Health view.

## When something fails

| Symptom | Likely cause | What to do |
| :--- | :--- | :--- |
| `ExportBudgetExceeded` | Gold grew past 15 MB | Nothing was replaced: the previous export is still live. Look at the per-file sizes in the log, then trim the exported span details or the history window |
| `reconcile` reports a failed check | the pipeline lost, duplicated or mislabelled data | Compare the failing invariant with `ops.pipeline_runs` (accepted vs committed vs loaded vs Silver) to find the stage |
| dbt unit test: `Referenced column "cached_input_tokens" not found` (Full mode) | the Docker stack predates Bronze migration 002 | `make up` (the `bronze-migrate` job upgrades the table), then re-run |
| `commit-drain` exit code 2 | another committer holds the lock | wait, or find the other process; never delete the lock row by hand |
| Vercel step fails with an auth error | `VERCEL_TOKEN` expired or was revoked | create a new token, `gh secret set VERCEL_TOKEN` |
