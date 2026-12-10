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
