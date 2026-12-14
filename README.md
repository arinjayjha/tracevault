# TraceVault

AI agent & LLM telemetry lakehouse: Python SDK → FastAPI gateway → durable landing → Apache Iceberg (Bronze) → DuckDB + dbt (Silver/Gold) → static Next.js + DuckDB-WASM UI.

The full design, stages, and decisions are in [docs/project-plan.md](docs/project-plan.md);
pinned versions and everything learned while building are in [docs/versions.md](docs/versions.md).

> Status: Stages 0–5 done (infra + spike, walking skeleton live at
> https://tracevault-swart.vercel.app, SDK + deterministic simulator, hardened gateway and
> committer, Silver/Gold dbt models with data-quality gates, Dagster orchestration with the Gold
> export and the CI/daily-refresh workflows). Next: Stage 6 (the full dashboard UI).

## Prerequisites
- WSL2 (Ubuntu) or Linux/macOS; keep this repo outside OneDrive/Dropbox.
- [`uv`](https://docs.astral.sh/uv/), `make`; Node + pnpm for the web app.
- Docker (Docker Desktop with WSL integration) for Full Mode only.

## Quick start (Lite Mode: no Docker)
```bash
make test        # unit, property and end-to-end tests
make sim-check   # same simulated day, two processes -> identical SHA-256
make demo-data   # Dagster: 30 simulated days -> landing -> Iceberg -> DuckDB -> dbt -> Parquet (~1.5 min)
make web-dev     # dashboard on http://localhost:3000 (reads apps/web/public/data)
make ci          # everything CI runs: lint, mypy, tests, pipeline, web build, browser test
```
`make help` lists every target. `make clean-data` deletes the local Lite data (`.data/`).

## Instrumenting an agent (SDK)
```python
import tracevault_sdk as tv

tv.configure(
    endpoint="http://localhost:8000",
    api_key="dev-key",
    agent_name="support-triage-agent",
    redact=tv.redact_pii,
)


@tv.trace_llm(provider="anthropic", model="claude-sonnet-5-5")
def draft_reply(prompt: str):
    return client.messages.create(...)  # token usage is read from the response


@tv.trace_tool
def lookup_order(order_id: str) -> dict: ...


@tv.trace_agent
def handle_ticket(message: str):
    lookup_order("A-17")
    return draft_reply(message)
```
- Spans are sent in the background: `export` never blocks or raises, the queue is bounded
  (oldest events are dropped and counted when full), transient errors are retried with
  full-jitter backoff honoring `Retry-After`, and pending spans are flushed at exit.
- Works in sync and async code. For thread pools use `pool.submit(tv.wrap(fn), ...)` so the
  work stays in the current trace. `with tv.span("name", tv.SpanType.RETRIEVAL) as s:` covers
  code that isn't a function.

## Simulated traffic
`tracevault-sim` generates ~2,000 traces/day across four agents, byte-identical for a given
date, with labelled chaos: 3% duplicate re-sends, 1% invalid events, garbage bodies, fake PII,
truncated payloads, and ~2 incidents/week (latency, error spikes, runaway tool loops). Each
day's ground truth is written to `.data/sim/labels/`.
```bash
uv run tracevault-sim --days 30                          # direct into landing (no server)
uv run tracevault-sim --days 1 --mode http --endpoint http://localhost:8000
uv run tracevault-sim --start 2026-01-15 --dry-run       # hashes only
```

## Full Mode (Docker: SeaweedFS + Postgres + Lakekeeper + gateway + committer)
The gateway (`:8000`) and the committer service (metrics on `:9101`) run as containers built
from `infra/Dockerfile`; landing files and the DLQ live in SeaweedFS, Bronze in Lakekeeper.
Lakekeeper gives every client the S3 endpoint `http://seaweedfs:8333`. Inside Docker that name
resolves automatically; on your machine it must point to localhost (one time):

```bash
# WSL: stop WSL from regenerating /etc/hosts, then add the entry
printf '\n[network]\ngenerateHosts = false\n' | sudo tee -a /etc/wsl.conf
echo '127.0.0.1 seaweedfs' | sudo tee -a /etc/hosts
make check-hosts
```
(Linux/macOS: only the second line. CI does the same in its workflow.)

```bash
make up          # build the app image, start everything, wait for init jobs + gateway health
make test-full   # simulator -> gateway -> committer -> Bronze, reconciled against the labels
make spike       # Stage 0 integration spike (Lite + Full mode)
make down        # stop (keeps data); `make nuke` also deletes volumes
uv run tracevault-sim --days 1 --mode http --api-key dev-key   # send traffic to the stack
```
The same checks run nightly in `.github/workflows/full-mode-integration.yml`.

## Operating the ingest side
Delivery is at-least-once from the SDK and exactly-once into Bronze: one committer at a time
(Postgres advisory lock in Full mode, a file lock in Lite), and a crash between the Iceberg
append and the `pending/` → `processed/` move is recovered by `landing_file`. Silver
deduplicates on `event_id`.

| Command | What it does |
| :--- | :--- |
| `tracevault-ingest commit-once` / `commit-drain` | one cycle / until `landing/pending` is empty |
| `tracevault-ingest committer` | long-running service; maintenance every `TRACEVAULT_MAINTENANCE_INTERVAL_S` (24 h) |
| `tracevault-ingest maintain` | 30-day retention, small-file compaction, snapshot expiry (> 7 days); while the service runs it only trims the local DuckDB mirror |
| `tracevault-ingest backfill [--dt D]` | re-commit `processed/` files missing from Bronze (idempotent) |
| `tracevault-ingest replay-dlq inspect` | DLQ records by reason and API key |
| `tracevault-ingest replay-dlq export --out F` / `submit F` | export rejected events, fix them, re-submit |

Exit code 2 means another committer holds the lock. The gateway answers `429` + `Retry-After`
when the backlog in `landing/pending` is too large or too old (the committer is behind), and
`503` when the landing write fails; nothing is acknowledged in either case.

## Transformations & data quality (dbt on DuckDB)
`make load` mirrors new Bronze rows into DuckDB (`raw.bronze_spans`, streamed in bounded
chunks; `tracevault-lakehouse load --full` rebuilds it). `make dbt` checks the mirror's freshness,
then builds and tests everything in `packages/transform`:

| Layer | Models | What happens there |
| :--- | :--- | :--- |
| Silver | `stg_spans` | append-only incremental: dedup on `event_id` (first committed copy wins), PII masking, effective-dated cost from `seeds/model_pricing.csv` (unpriced models get `NULL` + `UNPRICED`, never $0) |
| Intermediate | `int_traces`, `int_agent_hourly`, `int_hourly_anomaly_scores`, `int_trace_detail_set` | per-trace rollups (`is_complete` = root arrived and no orphaned spans), hourly metrics, robust modified Z-scores |
| Gold (contracts enforced) | `gold_traces_summary`, `gold_trace_spans`, `gold_hourly_metrics`, `gold_tool_reliability`, `gold_anomalies`, `gold_kpis` | what the dashboard reads; rebuilt in full every run |

Quality gates: generic and row-level tests, trace-structure tests, dbt unit tests (dedup and
anti-join, PII regexes, the pricing join across a price change, anomaly edge cases), and two
pytest checks in `packages/transform/integration/`. One proves that incremental Silver and Gold
equal a `--full-refresh` rebuild after late and duplicate data. The other proves that the anomaly
detector catches ≥ 80% of the injected incidents with ≤ 2 false positives per agent-week.
`make reconcile` checks a simulated run against the generator's ground truth, and
`make sql-lint` runs sqlfluff (part of `make lint`).

## Orchestration (Dagster) and the Gold export
One asset graph per mode in `packages/pipeline` (`tracevault_pipeline.definitions`). In Lite it
simulates, commits and loads; in Full it observes Bronze (the committer service owns writes)
and adds a daily `iceberg_maintenance` asset. Both continue with dbt → `ops_pipeline_runs` →
`gold_export`.

| Command | What it does |
| :--- | :--- |
| `make refresh` | `dagster asset materialize --select '*gold_export'` (Lite: `SIM_DAYS` days first) |
| `make orchestrate` | Dagster UI on http://localhost:3000 |
| `make e2e` | CI's end-to-end run: gateway + 200 traces over HTTP → `commit-once` → load → dbt → export → reconcile |
| `make export` / `make reconcile` | `tracevault-pipeline export` / `reconcile` on the current warehouse |

The export writes ZSTD Parquet with content-hashed names and a `manifest.json` (rows, bytes,
uncompressed bytes, `data_through`, git sha) into `apps/web/public/data`. A run fails if Gold
would exceed 15 MB, and the previous export is left untouched. A 30-day history is ~3.8 MB.
Scheduling, the daily deploy and the 60-day rule are covered in [docs/runbook.md](docs/runbook.md).

## Deploying the dashboard
Git auto-deploys are off; production is always a prebuilt output that includes the data:
`make web-data` (or `make demo-data`) then `make deploy`, and `make web-test-live` to check it.
`daily-refresh.yml` does the same every day once deploys are switched on (runbook).
