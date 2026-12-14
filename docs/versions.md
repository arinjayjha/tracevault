# Pinned working versions & Stage 0 spike findings

Verified on 2026-12-09 (WSL2 Ubuntu 22.04, Docker Desktop 28.5.1, Compose v2.40.3).

## Versions
| Component | Version | Where pinned |
| :--- | :--- | :--- |
| Python | 3.12.16 | `.python-version` (uv-managed) |
| uv | 0.13.13 | developer machine |
| PyIceberg | 0.12.0 (extras: `pyarrow`, `sql-sqlite`, `pyiceberg-core`) | spike script (move to package pyprojects in Stage 1) |
| PyArrow | 26.0.1 | transitive |
| DuckDB (Python) | 2.0.1 | spike script |
| SeaweedFS | 4.57 (`chrislusf/seaweedfs:4.57`, `weed mini`) | `infra/docker-compose.yml` |
| Lakekeeper | 0.15.1 (`quay.io/lakekeeper/catalog:v0.15.1`) | `infra/docker-compose.yml` |
| Postgres | 17 | `infra/docker-compose.yml` |
| aws-cli (init) | 2.43.5 | `infra/docker-compose.yml` |
| curl (init) | 8.24.0 | `infra/docker-compose.yml` |

## Findings
1. **`pyiceberg-core` is required** to write to tables with a `day()` partition transform in PyIceberg 0.12
   (`NotInstalledError` without it). Always install `pyiceberg[pyarrow,pyiceberg-core,...]`.
2. **Lakekeeper's warehouse S3 endpoint overrides the client's `s3.endpoint`.** The REST table config
   wins over catalog properties, so the stored endpoint must be reachable from *every* client.
   - `host.docker.internal:8333`: reachable from containers, **not** from the WSL host → rejected.
   - Chosen: `http://seaweedfs:8333` + host entry `127.0.0.1 seaweedfs` (`make check-hosts`).
     CI must add the same `/etc/hosts` line.
3. **Credentials:** STS and remote signing are disabled on the warehouse; Lakekeeper returns no
   credentials and PyIceberg uses its own static keys (`s3.access-key-id` / `s3.secret-access-key`).
   Lakekeeper accepted `aws-access-key-id` / `aws-secret-access-key` in the storage credential.
4. **Bootstrap/warehouse init is idempotent** via `GET /management/v1/info` (`"bootstrapped"`) and
   `GET /management/v1/warehouse` (name check). Lakekeeper validates storage access on warehouse creation.
5. **`docker compose up --wait` fails on one-shot init jobs that exit 0**, and `docker compose wait`
   ignores already-exited containers; `make up` uses `docker wait <id>` on `lakekeeper-init` instead.
6. **aws-cli ≥ 2.23** needs `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` /
   `AWS_RESPONSE_CHECKSUM_VALIDATION=when_required` for S3-compatible stores (set in `storage-init.sh`).
7. **PyIceberg 0.12 exposes `table.maintenance.expire_snapshots()`** and `table.inspect`; `table.delete()`
   with a row filter works (retention). Compaction support still to be checked in Stage 3.
8. **DuckDB 2.0.1:** `median()`/`mad()` work as window functions over
   `RANGE BETWEEN INTERVAL 24 HOURS PRECEDING AND INTERVAL 1 HOUR PRECEDING` (anomaly detector design OK).

## Stage 1 additions (2026-12-09)
| Component | Version | Where pinned |
| :--- | :--- | :--- |
| dbt-core / dbt-duckdb | 1.12.8 / 1.11.1 | `uv.lock` (group `transform`) |
| FastAPI / Pydantic / uvicorn | 0.166.0 / 2.14.4 / 0.56.0 | `uv.lock` |
| Node (fnm) / pnpm | 26.15.0 LTS / 12.28.0 | dev machine; CI uses `lts/*` + `packageManager` |
| Next.js / React / Tailwind | 16.5.1 / 19.3.1 / 4.3.3 | `apps/web/pnpm-lock.yaml` |
| @duckdb/duckdb-wasm | 1.33.1-dev57.0 (exact) | `apps/web/package.json` |
| apache-arrow (JS) | ^17 (must match duckdb-wasm's dependency) | `apps/web/package.json` |
| Playwright | 1.65.2 (Chromium headless shell 159) | `apps/web/package.json` |

9. **DuckDB 2.0 rejects new statements while a result is partially fetched** (`fetchone()` then
   another `execute()` on the same connection raises `ResourceInUseException`). Use
   `fetchall()` or the `scalar()` helper in `tracevault_lakehouse.loader`.
10. **Every DuckDB session must run in UTC** (`TimeZone=UTC` in dbt profile settings, loader and
    export connections, and DuckDB-WASM). Otherwise TIMESTAMPTZ renders/buckets in the machine's
    zone (seen: `+05:30`).
11. **dbt 1.12 only accepts `--project-dir/--profiles-dir` after the subcommand** (`dbt build --project-dir ...`).
12. **Next.js 16.5 scaffolds with `cacheComponents` + `partialPrefetching` on; both are unsupported
    with `output: "export"`** (bundled docs: `node_modules/next/dist/docs/app/guides/static-exports.md`).
13. **`@duckdb/duckdb-wasm`'s npm `latest` tag is a dev build** (`1.33.1-dev57.0`, June 2026; last
    numbered release 1.32.0). Pinned exactly. Its `apache-arrow` dependency (^17) must be the only
    Arrow copy: a newer Arrow breaks types and `instanceof` checks.
14. **Arrow rows: use `toJSON()`, never `toArray()`**: a `StructRow` also has `toArray()`, which
    drops column names (caught by the Playwright test: KPIs rendered `NaN`).
15. **pnpm 12 lockfiles are multi-document YAML** (`check-yaml --allow-multiple-documents`).
16. **Node 26 needs `libatomic1`** on Ubuntu 22.04 WSL (`apt-get install libatomic1`).
17. **Playwright Chromium on WSL** needs system deps: `sudo pnpm exec playwright install-deps chromium`.

## Deviations from the plan's directory layout
- New package **`packages/lakehouse`** (`tracevault_lakehouse`): settings, catalog factory, Bronze
  schema + migrations, storage helpers, and the Bronze->DuckDB loader. The plan had these under
  `contracts`/`ingestion`/`loader`; keeping them out of `contracts` stops the SDK from depending on
  PyIceberg, and one package avoids a near-empty `loader` package.

## Spike status
- Lite mode (SqlCatalog + local FS): **8/8 checks pass**.
- Full mode (Lakekeeper + SeaweedFS): **8/8 checks pass** (after adding the `seaweedfs` host entry, finding 2).

## Stage 2 additions (2026-12-10)
No new third-party dependencies: the SDK uses httpx + uuid-utils (already pinned), the simulator
only the standard library and the workspace packages.

18. **contextvars don't follow work into a `ThreadPoolExecutor`.** A pool thread runs in its own
    context, so a span started there begins a new trace. `tracevault_sdk.wrap(fn)` captures the
    caller's context; each call runs in `captured.copy()`, because one `Context` object can't be
    entered by two threads at once (`RuntimeError: cannot enter context`).
19. **`fork()` inherits the exporter's queue and possibly a held lock.** `os.register_at_fork`
    resets every live exporter in the child (fresh lock, empty queue, worker restarted lazily), so
    the parent's queued events are never sent twice.
20. **Python's `hash()` is salted per process.** All simulator randomness comes from
    `random.Random(sha256(seed:key))`; a test runs the dry-run under two `PYTHONHASHSEED`s.
21. **Pydantic's lax mode coerces numeric strings** (`"123"` -> `123`), so the simulator's
    "wrong type" corruption uses `"lots"`, which can never validate.
22. **Full-scale Lite run (30 days, `make demo-data` steps, WSL2 laptop):**
    417,807 accepted / 405,589 unique / 4,177 DLQ records; all reconciliation invariants hold
    (Bronze rows = expected accepted, Bronze distinct = Silver rows = valid unique, DLQ = expected).
    Timings: sim (direct) 70 s, commit-drain 24 s (9 cycles of ~50k), load 10 s, dbt 16 s.
    **Peak memory: load 1.0 GB, commit 0.63 GB**: neither streams yet (both build the whole
    cycle/scan in memory). Stage 3 must stream Arrow record batches as the plan says.
23. **Gold `trace_error_rate` (skeleton) counts a trace as failed if any attempt failed**, even
    when the retry succeeded (8.1% on the demo data). Stage 4's `gold_traces_summary` must use
    the root span's final status.
24. `fastapi.testclient` emits `StarletteDeprecationWarning` (httpx with Starlette's TestClient is
    deprecated in Starlette 1.10). Harmless for now; revisit when upgrading FastAPI.

## Deviations in Stage 2
- **Simulator HTTP mode uses the SDK's transport + retry policy, not the exporter queue.** Chaos
  needs raw bodies the exporter would never produce (non-JSON, contract violations), and both
  modes must send byte-identical bodies. The exporter itself is covered by its own tests and an
  end-to-end test (decorators -> exporter -> real gateway -> landing).
- **All simulated events are `schema_version` 1.** The v2 contract (cached/reasoning tokens)
  arrives in Stage 4; the simulator switches two agents to v2 then.
- Added `trace_retrieval` (RETRIEVAL spans) and `span()` context manager alongside the three
  decorators, plus `redact_pii` as a ready-made client-side redaction hook.

## Stage 3 additions (2026-12-13)
New pins: `prometheus-client` 0.26, `psycopg[binary]` 3.3.10, `s3fs`/`fsspec` 2026.9.0,
app image `python:3.12-slim` + uv 0.13.13 (`infra/Dockerfile`).

25. **PyIceberg 0.12 `append`/`overwrite` accept a `RecordBatchReader`, but not for partitioned
    tables** (it raises). Bronze is day-partitioned, so a cycle builds one Arrow table per landing
    file and `concat_tables` them; the cycle is capped by `max_events_per_cycle` instead.
26. **No rewrite-data-files action, and `dynamic_partition_overwrite` rejects `day()`
    transforms.** Compaction reads a day partition and writes it back with
    `overwrite(rows, overwrite_filter=<that day>)` in one transaction (checked on Lakekeeper/S3:
    2 files -> 1, row count unchanged).
27. **`expire_snapshots().by_ids(...).commit()` removes metadata only**; orphaned data files stay
    in the object store (no orphan-file cleanup in PyIceberg 0.12).
28. **s3fs needs explicit config for SeaweedFS:** path-style addressing, checksums
    `when_required` (as for aws-cli, finding 6) and **no listing cache**, or the committer and the
    backlog check miss new landing files. Set once via `fsspec.config.conf["s3"]`.
29. **Postgres advisory locks are per connection**, so the committer keeps the connection open for
    its lifetime and checks `pg_locks` before every append: if the session was killed, it stops
    instead of appending after a successor took over.
30. **The committer service holds the lock for life, so nothing else can run maintenance.** The
    service runs it itself every `TRACEVAULT_MAINTENANCE_INTERVAL_S` (24 h); `maintain` on the
    host then only trims the DuckDB mirror, which needs no committer lock.
31. **Mirror retention can't cause duplicate loads** even though it can delete the row holding
    `max(committed_at)`: every surviving mirror row is at or below the new watermark, and the rows
    above it were deleted from Bronze with the same cutoff (regression test in
    `test_maintenance.py`). No separate loader state table needed.
32. **Compose builds of one image tag from several services race** ("image already exists"):
    `make up` builds it once via `bronze-migrate`, then starts everything.
33. **Full-mode tests share a long-lived stack**, so they use a fresh simulator seed per run and
    count only rows/DLQ records received after the test started. The Postgres lock tests use a
    different lock id, since the committer container holds the real one.
34. **Committer at 30-day scale (Lite, 404,551 spans):** `commit-drain` 8.9 s, **peak RSS
    0.38 GB** (was 0.63 GB in finding 22: per-file Arrow tables instead of one Python list per
    cycle). Peak is bounded by `max_events_per_cycle` (50k), not by the backlog. `maintain` 0.8 s.
    The loader (1.0 GB) is still unstreamed: Stage 4.

## Deviations in Stage 3
- **Gzip is decoded in the handler, not a middleware**: one streaming `zlib` call capped at
  20 MB decompressed, after the 5 MB compressed check; same protection, no extra layer.
- **Maintenance runs inside the committer service** in Full mode (finding 30), not as a separate
  scheduled job.

## Stage 4 additions (2026-12-14)
New pins: `dbt-core` 1.12.8, `dbt-duckdb` 1.11.1, `sqlfluff` + `sqlfluff-templater-dbt` 4.6.0.

35. **PyIceberg 0.12's `to_arrow_batch_reader()` is not streaming across files.** It maps
    `batches_for_task` over every planned file in an executor and materializes the result list,
    so all files are read before the first batch comes out (560 MB RSS to drain 38 files /
    22 MB on disk). The loader plans the scan itself (`scan.plan_files()`), groups whole files
    into chunks of ~50k rows, and reads one chunk at a time with
    `ArrowScan(...).to_table(chunk)`. Reading now stays flat as data grows: 423 MB after the
    first chunk, 449 MB after nine (each chunk is ~26 MB of Arrow). It is also 3.5x faster (5.3 s
    vs 18.9 s for 407k rows). Peak RSS is still ~0.95 GB, but the rest is DuckDB's buffer
    cache during the inserts, not the scan. One transaction covers the whole load: a failure in
    any chunk rolls back the whole load (test in `test_loader.py`).
36. **Contract v2** (`SpanEventV2`, `schema_version: 2`) adds `cached_input_tokens` and
    `reasoning_tokens`, validated as subsets of input/output tokens. `parse_span_event`
    dispatches on the version, so a DLQ reason stays `("input_tokens",)` and does not get a
    union-member prefix. Bronze migration 002 adds both columns; the mirror picks up new
    Iceberg columns with `ALTER TABLE ADD COLUMN`. Anthropic usage counts cache reads *outside*
    `input_tokens`, so the SDK reports input = input + cache read + cache creation and
    cached = cache read. OpenAI-style details are mapped too.
37. **`attributes` is optional in Bronze but never null in the contract.** Iceberg can't tighten
    optional -> required, so the schema-agreement test names it as the one allowed exception.
38. **"Complete trace" means the root arrived *and* no span is orphaned.** In the 30-day data,
    556 spans have a parent that went to the DLQ, so "root arrived" alone would let broken
    waterfalls into trace KPIs and fail the parent-exists test.
39. **Pricing verified 2026-12-14** (platform.claude.com pricing page): Opus 5.5 $4/$20 (cache read
    $0.20), Sonnet 5.5 $2/$10 ($0.10), Haiku 5.5 $0.10/$0.50 ($0.01, prompts <= 100K tokens),
    Opus 5 $5/$25 ($0.50), Sonnet 5 $2/$10 ($0.20), Sonnet 4.6 $3/$15 ($0.30), Haiku 4.5 $1/$5
    ($0.10). None of these models has had a real mid-life price change, so the seed holds real
    prices only; the price change is exercised in the pricing unit test's fixture instead of
    being invented in the seed. Not modelled: Haiku 5.5's > 100K tier, cache writes, batch,
    data residency.
40. **The plan's anomaly thresholds raised ~11 false alarms per agent-week** on the 30-day data
    (340 in total, up to 35 in one agent-week) while catching 7/9 incidents. Two causes:
    - *p95 at 10-40 traces an hour is the 2nd-3rd slowest trace.* Two or three traces that hit
      the 30 s tool timeout and then succeeded on retry push one hour's p95 up 3-5x with nothing
      wrong. A latency incident (3-5x on every span) moves the *median* too, while those
      clusters never moved it more than 1.6x. So a p95 flag now also needs the hour's median
      duration at >= 2x its own 24 h baseline median.
    - *One failed trace in a quiet hour* (1/14 = 7%) tripped the 5-point error-rate rule. Both
      error-rate rules now need >= 3 failed traces in the hour.
    - Only degradations are flagged (z > 3.5, not |z| > 3.5).

    The plan's floors (0.02, 5% of the median) and its 10-trace / 12-hour minimums are unchanged.
    Result on the same data: the statistical detector catches 6/6 latency and error incidents
    with **3 false positives in 30 days (max 1 per agent-week)**. The three runaway-loop
    incidents are caught by the rule detector, which flags exactly the 92 injected runaway
    traces and nothing else.
41. **COST_OUTLIER is "above 2x the agent's 30-day p99"**, not "above p99". Above p99 flags 1%
    of traces by construction (581 rows in 30 days) and buries the feed; at 2x p99 the 30-day
    data has 2.
42. **Floating-point sums made incremental Gold differ from a full rebuild.** Incremental Silver
    stores rows in a different physical order, and a DOUBLE `sum`/`avg` depends on the order
    rows are added in. The equivalence test caught it on `gold_kpis.total_cost_usd`. Money is
    now summed as `DECIMAL(18,10)`, which is exact (`sum_usd`/`avg_usd` macros), then cast to
    DOUBLE.
43. **A dbt unit test with `input: this` fails on a fresh warehouse**, because unit tests run
    before the model exists and dbt reads the fixture's columns from the live relation. The
    dedup test's `this` fixture is `format: sql` (only `event_id` and `committed_at` are read).
44. **dbt-duckdb resolves the seed CSV path against the working directory**, so dbt runs from
    the repo root with `--project-dir` (as the Makefile does); the pytest harness does the same.
45. **sqlfluff 4.6 with the dbt templater opens a DuckDB connection to compile**, so
    `make sql-lint` points it at a throwaway file. Excluded rules: LT09 (short selects stay on
    one line), ST06 (Gold column order follows the contract). `hour`, `day`, `value`, `rule` and
    `metric` are allowed as identifiers because they are contract column names.

46. **30-day Lite verification** (58,803 traces, 399,510 spans, fresh data dir):
    - Pipeline steps: sim 47.8 s; `commit-drain` 10.4 s at 0.39 GB; load 4.4 s at 1.0 GB
      (finding 35); `make dbt` (freshness + build, PASS=100) ~20 s; a no-op rebuild ~14 s.
    - `make reconcile`: 10/10 invariants hold. Bronze = mirror = accepted = 407,441; DLQ = 4,075;
      Silver = 395,464 distinct events; error, timeout and retry counts equal the labels; all
      4,019 PII events are redacted; the 92 runaway traces are flagged exactly.
    - 14-day anomaly-quality fixture: **4/4 incidents caught, 2 false positives** (two different
      agents, one each).

## Deviations in Stage 4
- **Loader**: whole-file chunks through `ArrowScan`, not `to_arrow_batch_reader()` (finding 35).
- **`is_complete`** is structural: the root arrived and no span is orphaned (finding 38).
- **Pricing seed**: real prices only; the historical price change lives in a unit-test fixture
  (finding 39).
- **Anomaly rules**: median corroboration for p95, >= 3 failed traces for error rate,
  degradations only (finding 40); COST_OUTLIER at 2x p99 (finding 41).
- **Quality-test scoring**: an incident is caught by any anomaly of its agent inside its window.
  An anomaly within 2 h after an incident's end is not a false positive, because an hourly
  window can straddle the end of an incident.
- **`gold_tool_reliability.avg_attempts`** = calls / attempt-1 calls (a retry chain has no id of
  its own). **`gold_hourly_metrics`** groups by span start hour; `model_name` is null for
  non-LLM spans.
- **`int_trace_detail_set`** (the traces whose spans are exported) is a separate intermediate
  model, so `gold_traces_summary.has_span_details` and `gold_trace_spans` share one definition.

## Stage 5 additions (2026-12-14)
New pins (`uv.lock`): `dagster` 1.13.33, `dagster-dbt` 0.29.33, `dagster-webserver` 1.13.33
(dev group, for `make orchestrate`). CI actions moved off the deprecated Node 20 runtime:
`actions/checkout@v7`, `actions/setup-node@v7`, `pnpm/action-setup@v6`,
`actions/upload-artifact@v7`, `astral-sh/setup-uv@v10.4.2`. setup-uv has no floating major
tag any more, so it is pinned to the release. Vercel CLI 68.9.0 (pinned in `daily-refresh.yml`).

47. **Dagster rejects string annotations on `context`.** With `from __future__ import annotations`,
    `@asset` fails with "Cannot annotate `context` parameter with type AssetExecutionContext".
    `definitions.py` is the one module without the future import. Use `context.run.run_id`,
    because `context.run_id` is deprecated. The remaining `context.op` deprecation warnings come
    from dagster-dbt itself.
48. **`MaterializeResult` is generic in Dagster 1.13**, so mypy --strict wants
    `MaterializeResult[Any]`. A module-level alias (`Materialized`) works at runtime too: Dagster
    accepts the subscripted return annotation.
49. **`observe` is not exported from `dagster` in 1.13** (it lives in a private module). The
    Full-mode test observes Bronze through an asset job,
    `define_asset_job(..., AssetSelection.all(include_sources=True))` (`include_sources` is
    beta), and reads the data version from `get_asset_observation_events()`.
50. **dagster-dbt runs `dbt build --select fqn:*`.** dbt still runs the source tests on
    `raw.bronze_spans` through indirect selection. Dagster logs those as `AssetObservation`s with
    a warning, because they are outside its asset-check selection. The warning is harmless, and
    a failing source test still fails the run.
51. **A long-running local Full stack keeps the Bronze schema it started with.** The Full-mode
    dbt run failed with `Referenced column "cached_input_tokens" not found` because the stack
    predated migration 002. `make up` rebuilds the image and re-runs the one-shot
    `bronze-migrate` job ("at migration 2"). After that, all 5 Full-mode tests pass (44 s). The
    nightly workflow always starts a fresh stack, so it is not affected. This is in the runbook.
52. **DuckDB rounds `ROW_GROUP_SIZE` up to whole vectors** (2,048 rows): with 50,000 requested,
    the largest row group in `traces.*.parquet` holds 51,200 rows.
53. **30-day Lite verification through Dagster** (`make demo-data` in a tmp data dir:
    `dagster asset materialize --select '*gold_export'`, then reconcile):
    - **1 min 15 s wall time, 1.1 GB peak RSS**, inside the plan's 3–5 min target. dbt
      PASS=100. Reconcile 10/10 (Bronze = mirror = 407,441; Silver = 395,464; 92 runaway traces).
    - Gold export **3.82 MB of the 15 MiB budget**:

      | view | rows | bytes | uncompressed |
      | :--- | ---: | ---: | ---: |
      | traces | 58,803 | 3,050,995 | 5,699,027 |
      | trace_spans | 8,071 | 497,381 | 1,554,338 |
      | hourly_metrics | 8,637 | 248,034 | 622,208 |
      | anomalies | 115 | 10,322 | 21,016 |
      | tool_reliability | 240 | 6,073 | 9,072 |
      | pipeline_runs | 1 | 3,634 | 790 |
      | kpis | 1 | 1,331 | 200 |

    - The **DuckDB 2.0.1 CLI** (release binary) reads all seven files, and its row counts equal
      the manifest. Every column is ZSTD. The CLI now warns about unquoted table-function
      arguments, so write `read_parquet('*.parquet')`. The manifest also equals the warehouse
      tables (asserted in `test_pipeline_dagster.py` and `test_pipeline_full_mode.py`).
    - CI's end-to-end run (200 traces over HTTP → reconcile → export) takes ~21 s, and the export
      is ~100 KB.

## Deviations in Stage 5
- **`ops_pipeline_runs` runs before `gold_export`** (the plan lists it after), so each export
  carries the run that produced it.
- **`export_wasm.py` and `reconcile.py` moved** from `packages/transform/scripts/` into
  `packages/pipeline/tracevault_pipeline/`, behind the `tracevault-pipeline` CLI.
- **Two front doors, one set of steps**: Dagster assets and `tracevault-pipeline run` both call
  `tracevault_pipeline.steps`. CI's end-to-end run uses the plain runner after the HTTP +
  `commit-once` leg. The Dagster graph is tested end to end by pytest in Lite mode, and against
  the Docker stack in Full mode.
- **Dagster schedules are defined but stopped.** GitHub Actions schedules the public demo. Full
  mode adds an hourly `refresh` schedule next to the daily `maintenance` one.
- **`daily-refresh.yml` gates the deploy**: the site is built and smoke-tested before it
  deploys, and the live URL is smoke-tested after. Deploying needs both the `VERCEL_TOKEN`
  secret and the `DAILY_DEPLOY=true` variable (`docs/runbook.md`). Keep-alive is a monthly
  `PUT .../workflows/daily-refresh.yml/enable`, not a commit.
