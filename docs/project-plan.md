# Project Plan: TraceVault — AI Agent & LLM Telemetry Lakehouse (v3)

> **Elevator Pitch:** An end-to-end, $0-cost observability lakehouse for AI agents and LLM workflows.
> - A custom Python SDK captures distributed execution traces (prompts, tool calls, token usage, latency, retries) using **OpenTelemetry GenAI-aligned** field names.
> - A FastAPI gateway writes each batch to a durable landing zone before acknowledging it and routes bad records to a Dead-Letter Queue (DLQ).
> - A single committer loads the landed batches into an **Apache Iceberg** Bronze table exactly once.
> - **DuckDB + dbt Core** build tested Silver/Gold marts, orchestrated by **Dagster**.
> - An always-live, static analytics UI (**Next.js + DuckDB-WASM**) queries the Gold data directly in the browser.

---

## 1. Core Engineering Goals & $0 Constraints

- **Zero Cloud Bill ($0/month):** No AWS/GCP/Snowflake credit cards required.
  - **Full Mode (`make up`):** Docker Compose starts these services:
    - **SeaweedFS** (S3-compatible object store)
    - **Postgres**
    - **Lakekeeper** (Iceberg REST catalog)
    - the **FastAPI gateway**
    - the **committer** (single replica)

    Dagster runs alongside it via `make orchestrate` (`dagster dev`).
    *(MinIO is not used. Its community edition stopped shipping Docker images in Oct 2025, went into maintenance mode in Dec 2025, and its repository has since been archived. See ADR-003.)*
  - **Lite Mode (`make lite`, used by CI and the daily refresh):** No Docker. A PyIceberg `SqlCatalog` (SQLite) and a local-filesystem warehouse replace Lakekeeper and SeaweedFS; landing and DLQ files go to `./.data/`. The code is the same and only config changes (`TRACEVAULT_MODE=full|lite`).
  - **Always-Live Public Demo:** A scheduled GitHub Actions workflow does the following:
    1. Runs the Lite pipeline over a deterministic, seeded 30-day synthetic history.
    2. Exports ZSTD Gold Parquet.
    3. Builds the static Next.js site.
    4. Deploys it to **Vercel** (Hobby tier) with `vercel deploy --prebuilt`.

    **No data files are committed to git.** Visitors query the data in their browser with **DuckDB-WASM**, so backend compute costs $0.
- **SWE-First Rigor:**
  - **Explicit delivery semantics:** at-least-once from the SDK, exactly-once into Bronze, and a dedup safety net in Silver.
  - **Correctness checks:** idempotent pipelines, strict schema contracts, a DLQ, and reconciliation tests that compare row counts against ground truth.
  - **CI quality gates:** `pytest`, Hypothesis, `dbt build`, dbt unit tests, `sqlfluff`, and Playwright.
  - **Documentation and evidence:** ADRs and **measured** benchmarks.

### Non-Goals (keep scope honest)
- Not a real-time stream processor. The target is **≤ 60 s** from span emission to Bronze visibility (micro-batch).
- Not multi-tenant, and the public UI has no auth.
- Not a replacement for Langfuse, Arize Phoenix, LangSmith, or Helicone. TraceVault is the **lakehouse/analytics layer** that tools like those could feed. The README answers "why not just use Langfuse?" directly.

---

## 2. System Architecture

```text
+-----------------------+   HTTP/JSON (batched, gzip, API key)   +------------------------------+
|  Python Telemetry SDK | -------------------------------------> |  FastAPI Gateway (1 worker)  |
|  bg thread, bounded   |   full-jitter retry, honors 429 +      |  size limits, per-event      |
|  deque, never blocks  |   Retry-After, idempotent event_id     |  Pydantic v2 validation      |
+-----------------------+                                        +--------------+---------------+
                                                                                |
                                         +--------------------------------------+-----------------+
                                         | valid events                                           | invalid / corrupt
                                         v                                                        v
                    +-----------------------------------------+                  +---------------------------+
                    | LANDING (written BEFORE 202 ack)        |                  | DLQ  dlq/dt=YYYY-MM-DD/   |
                    | landing/pending/dt=.../<id>.jsonl.gz    |                  | + replay CLI              |
                    +--------------------+--------------------+                  +---------------------------+
                                         |  Committer: single instance (lock), every 30 s / 50k events,
                                         |  1 Iceberg append per cycle, then pending/ -> processed/
                                         v
                    +-----------------------------------------+
                    | BRONZE: Apache Iceberg  bronze.raw_spans |
                    | Full: Lakekeeper + SeaweedFS             |
                    | Lite: SqlCatalog + local filesystem      |
                    +--------------------+--------------------+
                                         |  Bronze loader (PyIceberg scan, committed_at > watermark)
                                         v
                    +-----------------------------------------+
                    | warehouse.duckdb                         |
                    |  raw.bronze_spans   (append-only mirror) |
                    |  silver.stg_spans   (dbt incremental)    |
                    |  gold.*             (dbt tables, contracts) |
                    +--------------------+--------------------+
                                         |  export: ZSTD Parquet + manifest.json (asserted < 15 MB)
                                         v
                    +-----------------------------------------+
                    | Next.js static export on Vercel          |
                    | DuckDB-WASM (Web Worker): charts, trace  |
                    | waterfall, tool reliability, SQL editor  |
                    +-----------------------------------------+
```

### Where each layer lives (stated explicitly in README and ADR-006)
| Layer | Storage | Format | Retention |
| :--- | :--- | :--- | :--- |
| Landing (`pending/`, `processed/`) | Object store (Full) / `./.data` (Lite) | JSONL.gz | 30 days (contains raw PII) |
| DLQ | Object store / `./.data` | JSONL.gz | 30 days (contains raw PII) |
| **Bronze** | **Apache Iceberg** | Parquet + Iceberg metadata | 30 days |
| Raw mirror, Silver, Gold | **DuckDB file** `warehouse.duckdb` | DuckDB tables | Mirror 30 days; Silver/Gold unlimited (PII-redacted) |
| Serving | Static files on Vercel | ZSTD Parquet + `manifest.json` | Replaced on each deploy |

**Iceberg is the system of record for raw data. Silver and Gold are DuckDB tables**, not Iceberg tables. This is a deliberate, pragmatic choice (ADR-006): DuckDB is the compute engine, the Gold data is small, and the serving layer is Parquet anyway.

### Key design decisions
1. **Durable landing before ack (ADR-004).** The gateway never acknowledges data that exists only in memory.
2. **Committer tracks files, not a high-water mark.** Concurrent uploads finish out of order: a slow upload with an earlier key can become visible *after* a later key. A single "watermark over filenames" would skip it forever. So the committer:
   1. Lists the *complete* files in `pending/`, oldest first, and takes whole files until it reaches **`max_events_per_cycle = 50_000`**. On local disk, files are written as `*.tmp` and then atomically renamed, so the committer never sees a half-written file. On S3, an object is only visible once its upload has finished.
   2. Writes the events from those files in **one** Iceberg append, streaming them as Arrow record batches so memory stays flat. Every row carries `landing_file` and `committed_at`. **`commit-drain`** repeats `commit-once` until `pending/` is empty. Lite mode and the daily refresh use it, so a 30-day backlog of about 420k spans becomes about 9 commits of bounded size instead of one huge one.
   3. Moves the committed files to `processed/` (copy + delete).
   4. **Crash recovery:** on startup, for any file still in `pending/`, it checks whether that `landing_file` already exists in Bronze. If it does, it only moves the file. This gives **exactly-once into Bronze**. Silver's dedup on `event_id` is a second safety net.
3. **Exactly one committer.** Two concurrent Iceberg appends would cause commit conflicts and duplicate data. The committer takes a lock (a Postgres advisory lock in Full mode, a file lock in Lite mode) and exits if another instance holds it. In Full mode the committer is a Compose service, and Dagster does **not** run a second one.
4. **`committed_at` is strictly increasing.** The committer sets it once per cycle to `max(now, last_committed_at + 1 µs)`, persisting `last_committed_at` in the Iceberg snapshot summary. Because cycles run one after another, the Bronze loader's watermark (`committed_at > max(committed_at) in mirror`) can never skip a row. A watermark on `ingested_at` *would* skip rows: a file that lands late can carry an older `ingested_at` than rows that were already loaded.
5. **Bronze → DuckDB through PyIceberg, not a dbt/DuckDB Iceberg integration.** Both of the alternatives are changing fast. dbt v2 introduces `catalogs.yml`, the dbt-duckdb Iceberg plugin is old and experimental, and DuckDB 2.0 renamed its Iceberg `ATTACH` options. The DuckDB extension also only supports REST catalogs on S3/GCS storage, so it can't read Lite mode's SQLite catalog. A ~50-line PyIceberg loader works identically in both modes, and the `committed_at` filter is pushed down into the scan. The Stage 0 spike may still use DuckDB `ATTACH` for ad-hoc querying in Full mode, but nothing depends on it.

---

## 3. Development Environment & Toolchain (decide on Day 1)

- **Develop inside WSL2 (Ubuntu) on Windows 11, with the repo outside OneDrive** (e.g. `~/code/tracevault` in WSL).
  - OneDrive sync fights with `.git`, `.venv`, `node_modules`, and DuckDB's file lock, and file I/O on `/mnt/c` from WSL is slow.
  - Docker Desktop with the WSL2 backend works on Windows 11 Home.
  - `make`, shell scripts, and Linux paths then match CI exactly.
- **`.gitattributes` with `* text=auto eol=lf`.** Scripts checked out with Windows CRLF line endings fail inside Linux containers with confusing `\r` errors.
- **Pinned versions:**
  - **Python 3.12** via `uv` (supported by dbt, Dagster, and PyIceberg), with `uv.lock` committed.
  - **Node (current LTS)** with `pnpm`, and `pnpm-lock.yaml` committed.
  - **Container images** pinned to specific tags. Never use `latest`.
  - The Stage 0 spike records the working version set for PyIceberg, DuckDB, dbt-core, dbt-duckdb, Dagster, Lakekeeper, and SeaweedFS in `docs/versions.md`.
- **DuckDB file lock:** only one process can open `warehouse.duckdb` for writing, and while it does, no other process can open the file at all. Close DuckDB CLI/IDE connections before running the pipeline. For ad-hoc analysis while the pipeline runs, query the exported Parquet files instead.

---

## 4. UI Design System & Color Palette

A sleek, high-contrast **Dark-Mode Observability** aesthetic, inspired by Linear and Datadog.

### Core Brand Palette (From Your Swatch)
| Role | Swatch Name | Hex Code | Usage in UI |
| :--- | :--- | :--- | :--- |
| **Canvas / Base** | Obsidian Black | `#000000` | Main application background, SQL editor canvas, chart backgrounds. |
| **Elevated Surface** | Deep Eggplant | `#4C1543` | Sidebar navigation, active table rows, modal headers, hover states (use at `20%–40%` opacity over black for subtle cards, e.g., `#180816`). |
| **Card / Border** | Muted Plum | `#542B44` | Decorative card borders, dividers, badge backgrounds, inactive tabs. |
| **Primary Accent** | Orchid Lavender | `#CA82D1` | Primary CTAs, active chart lines/bars, highlighted SQL keywords, active navigation indicators, KPI highlights, focus rings. |

### Supporting Accessibility & Semantic Tokens
- **Primary Text:** `#F5EFF7` (soft off-white with a subtle lavender tint).
- **Secondary / Muted Text:** `#A895AC` (≈7.5:1 on black, ≈5:1 on eggplant). Used for timestamps, labels, and table headers.
- **Interactive Border:** `#8A5A7E` (≈3.8:1 on black). Muted Plum `#542B44` is only ≈1.8:1, which fails the WCAG 3:1 rule for UI controls, so inputs, selects, and the SQL editor frame use this lighter plum instead.
- **Text on Orchid buttons:** black `#000000` (≈7.6:1). White on orchid is only ≈2.8:1 and fails.
- **Success / Healthy:** `#34D399` · **Warning / Latency Spike:** `#FBBF24` · **Error / Failed:** `#F43F5E`.
  - Semantic colors are used for icons, chart marks, and badge fills.
  - Small *text* on eggplant surfaces uses Primary Text, because rose on eggplant is only ≈3.8:1.
- **Never rely on color alone:** semantic colors always come with an icon or text label.
- **Categorical chart palette:** about 6 hues, with Orchid as series 1. They must not overlap the semantic colors and must pass a color-vision-deficiency check (finalized in Stage 6).
- **Typography:** `Inter` or `Geist Sans` for UI text; `JetBrains Mono` for IDs, JSON, and the SQL editor.

---

## 5. Monorepo Directory Structure

```text
tracevault/
├── .github/workflows/
│   ├── ci.yml                      # Every PR: lint, typecheck, unit/property tests, dbt, e2e lite pipeline, Playwright
│   ├── full-mode-integration.yml   # Nightly + manual: docker compose (SeaweedFS, Postgres, Lakekeeper) integration tests
│   └── daily-refresh.yml           # Cron + manual: seeded 30-day lite pipeline → export → vercel build/deploy --prebuilt
├── docs/
│   ├── architecture.md             # Diagrams, data flow, delivery semantics
│   ├── versions.md                 # Pinned working version set (from the Stage 0 spike)
│   ├── runbook.md                  # DLQ replay, backfill, full refresh, snapshot expiry, re-enabling cron
│   └── adr/                        # 001–006 (see Stage 7)
├── infra/
│   ├── docker-compose.yml          # seaweedfs, storage-init, postgres, lakekeeper, lakekeeper-init, gateway, committer
│   ├── .env.example                # Local credentials (real .env is gitignored)
│   ├── seaweedfs/s3.json           # S3 identities/keys for SeaweedFS
│   ├── storage-init.sh             # aws-cli: create `lakehouse` + `dlq` buckets (idempotent)
│   └── lakekeeper-init.sh          # Bootstrap + create warehouse (idempotent: "already exists" = success)
├── packages/                       # uv workspace; each member has its own pyproject.toml
│   ├── contracts/tracevault_contracts/
│   │   ├── spans.py                # Pydantic v2 models, discriminated by schema_version (1, 2)
│   │   ├── arrow_schema.py         # Explicit PyArrow/Iceberg schema (test asserts parity with Pydantic)
│   │   └── migrations/             # 001_create_raw_spans.py, 002_add_v2_token_columns.py
│   ├── sdk/tracevault_sdk/
│   │   ├── exporter.py             # Background thread, bounded deque, batching, retry, fork-safety
│   │   ├── tracing.py              # @trace_agent / @trace_llm / @trace_tool + context managers (sync + async)
│   │   ├── context.py              # contextvars propagation + copy_context helper for thread pools
│   │   └── redaction.py            # Optional client-side redaction hook
│   ├── simulator/tracevault_sim/
│   │   ├── generate.py             # Seeded per-day span generation (synthetic timestamps; no real sleeping)
│   │   ├── scenarios.py            # Agent personas, diurnal curve, incident schedule, chaos + ground-truth labels
│   │   └── cli.py                  # --mode http|direct, --start/--end dates, --dry-run
│   ├── ingestion/tracevault_ingest/
│   │   ├── app.py                  # FastAPI: /v1/traces/batch, /health, /metrics
│   │   ├── processing.py           # process_batch(raw_bytes) — shared by HTTP path and direct path
│   │   ├── storage.py              # fsspec-backed object store / local FS (atomic writes)
│   │   ├── landing.py, dlq.py
│   │   ├── committer.py            # Single-instance lock, cycle, crash recovery, /metrics on :9101
│   │   ├── maintenance.py          # Snapshot expiry, compaction, 30-day retention
│   │   ├── cli.py                  # migrate | commit-once | commit-drain | replay-dlq | backfill | maintain
│   │   └── tests/
│   ├── transform/                  # dbt Core + dbt-duckdb
│   │   ├── dbt_project.yml, profiles.yml (full + lite targets)
│   │   ├── seeds/model_pricing.csv # Effective-dated pricing
│   │   ├── models/{staging,intermediate,marts}/
│   │   ├── tests/                  # Singular + generic tests; unit tests in model YAML
│   │   └── scripts/export_wasm.py  # Gold → ZSTD Parquet + manifest.json, size-budget assertion
│   ├── loader/tracevault_loader/   # Bronze (Iceberg) → raw.bronze_spans (DuckDB) incremental loader
│   └── pipeline/tracevault_pipeline/  # Dagster definitions (dagster-dbt), mode-aware asset selection
├── apps/web/                       # Next.js (latest stable, App Router, output: 'export') + Tailwind v4 + DuckDB-WASM
│   ├── public/data/                # Populated at build time only (gitignored); `make web-data` for local dev
│   ├── src/app/                    # / (overview), /traces, /anomalies, /tools, /sql
│   ├── src/components/             # Waterfall, KPI cards, charts, SQL editor, freshness badge
│   ├── src/lib/duckdb.ts           # Singleton DuckDB-WASM in a Web Worker
│   ├── src/lib/arrow.ts            # Arrow → plain JS conversion (BigInt, timestamps, lists)
│   ├── vercel.json                 # { "git": { "deploymentEnabled": false } }
│   └── e2e/                        # Playwright smoke tests
├── bench/                          # Reproducible benchmark scripts + results JSON (environment noted)
├── .gitattributes                  # * text=auto eol=lf
├── .pre-commit-config.yaml         # ruff, sqlfluff, prettier, check-added-large-files
├── pyproject.toml                  # uv workspace root (ruff, mypy, pytest config)
├── Makefile                        # up | down | lite | sim | orchestrate | test | e2e | bench | web | web-data
└── README.md
```

---

## 6. Data Model & Schema Design

Field names follow **OpenTelemetry GenAI semantic conventions** where one exists (`input_tokens`/`output_tokens` ↔ `gen_ai.usage.*`, `model_name` ↔ `gen_ai.request.model`). IDs use the **W3C Trace Context** format, so an OTLP endpoint is a natural later extension.

### Event contract (`tracevault_contracts.spans`)
- **One event = one completed span**, emitted when the span ends. A parent therefore arrives *after* its children. The root span arrives last, and that marks the trace as complete.
- **Strict validation** (`extra="forbid"`). Unknown fields go to the DLQ, which makes contract drift visible rather than silent.
- **`schema_version` selects the model:** v1 or v2. v2 adds two optional fields.
- **Contract tests** check that the Pydantic models, the PyArrow schema, and the Iceberg schema agree.

### Bronze Layer (`bronze.raw_spans` — Apache Iceberg)
Append-only, partitioned by `days(start_time)`. Enums are stored as strings and checked in dbt with `accepted_values`.

| Column | Iceberg type | Notes |
| :--- | :--- | :--- |
| `event_id` | string | UUIDv7 (`uuid-utils`; the stdlib only gained `uuid7` in 3.14). Idempotency key. SDK retries re-send the same value. |
| `schema_version` | int | 1 or 2. |
| `trace_id` | string | 32 lowercase hex characters (W3C). |
| `span_id` | string | 16 lowercase hex characters (W3C). |
| `parent_span_id` | string, nullable | Null for the root span. |
| `session_id` | string, nullable | Groups multi-turn conversations. |
| `agent_name` | string | e.g. `support-triage-agent`. |
| `span_type` | string (enum) | `AGENT_STEP`, `LLM_CALL`, `TOOL_CALL`, `RETRIEVAL`. |
| `span_name` | string | e.g. `plan`, `chat`, `search_docs`. |
| `provider`, `model_name` | string, nullable | Required for `LLM_CALL`. |
| `tool_name` | string, nullable | Required for `TOOL_CALL`. |
| `status` | string (enum) | `OK`, `ERROR`, `TIMEOUT`. |
| `attempt` | int | 1-based. A retry is a **separate sibling span** (same parent, same `span_name`/`tool_name`) with `attempt > 1`. |
| `error_type`, `error_message` | string, nullable | e.g. `RateLimitError`. The message is truncated to 1 KB. |
| `input_tokens`, `output_tokens` | int, nullable | |
| `start_time`, `end_time` | timestamptz (µs) | The SDK reads the wall clock once at span start, then derives `end_time = start_time + perf_counter duration`, so a clock jump can't distort span durations. |
| `input_payload`, `output_payload` | string, nullable | JSON text truncated to 8 KB. **Truncated JSON is no longer valid JSON**; the UI handles this. |
| `payload_truncated` | boolean | |
| `attributes` | map<string,string> | Extensibility. |
| `environment`, `sdk_version` | string | |
| `ingested_at` | timestamptz | Set by the gateway when the request is received. Informational only; never used as a watermark. |
| `landing_file` | string | Lineage, and the key for crash recovery. |
| `committed_at` | timestamptz | Set by the committer, strictly increasing. **The incremental watermark.** |
| *(v2)* `cached_input_tokens` | int, nullable | **Subset of** `input_tokens`. |
| *(v2)* `reasoning_tokens` | int, nullable | **Subset of** `output_tokens` (billed as output). |

**Schema evolution:** migrations run in order (`001` creates the v1 table, `002` uses `update_schema()` to add the v2 columns). The pipeline applies them before any commit, so every fresh Lite run actually evolves the table. Older rows read the new columns as null and no files are rewritten. Two agents emit v2 and two stay on v1, deterministically, so both versions always coexist.

### DLQ (`dlq/dt=YYYY-MM-DD/*.jsonl.gz`)
`raw_body`, `error_reason` (Pydantic errors as JSON), `event_index` (null if the whole body was unparseable), `received_at`, `source_ip_hash` (salted SHA-256), `api_key_id` (a key *name*, never the secret).

### Silver (`silver.stg_spans` — dbt incremental)
- **Source:** `raw.bronze_spans`, a plain DuckDB table loaded by the Bronze loader. Because it is a normal table, `dbt source freshness` (`loaded_at_field: committed_at`) works.
- **Incremental:** `incremental_strategy='append'`.
  - Each run selects rows with `committed_at > max(committed_at)` already in Silver.
  - It removes duplicates within that batch with `QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY committed_at, ingested_at) = 1`.
  - It then **anti-joins** against `event_id`s already in Silver, so the first copy of an event always wins.
  - Late-arriving spans need no special lookback: they have a new `committed_at`.
- **Derived columns (row-local only):** `duration_ms` and `is_retry` (`attempt > 1`).
  - **Rule:** an append-only incremental model may only derive values from the row itself. Anything that depends on *other* rows of the same trace (such as `trace_offset_ms`) is computed in Gold, which is rebuilt in full every run. An append batch only sees the new rows and can't correct earlier ones, so a late-arriving span would otherwise break the incremental-equivalence test.
- **PII redaction:**
  - Implemented with DuckDB `regexp_replace`, which uses RE2 syntax (no lookarounds).
  - **What it masks:** emails; card-number-shaped digit runs (13–19 digits with optional spaces or dashes, deliberately over-matching since regex can't check Luhn); common API-key prefixes; phone numbers.
  - **Where it applies:** payloads and `error_message`.
  - **Testing:** dbt unit tests with fixtures that should and should not match.
  - **Limits:** this is *best-effort*. The SDK's 8 KB truncation can cut an email in half, so the defense-in-depth controls below matter.
- **Cost:** joined to an **effective-dated pricing** seed (`start_time >= valid_from AND (valid_to IS NULL OR start_time < valid_to)`).
  - `cost = (input − cached)·in_price + cached·cached_price + output·out_price` (per 1M tokens).
  - Non-LLM spans cost `0`.
  - An LLM span with no matching price gets `estimated_cost_usd = NULL` and `cost_status = 'UNPRICED'`. Cost is never silently set to $0.
- **PII defense in depth:**
  - An opt-in client-side redaction hook in the SDK.
  - 30-day retention on landing, DLQ, Bronze, and the raw mirror.
  - Only Silver and the layers built from it are ever exported.

### Gold (dbt `table` materialization, **model contracts enforced**, exported to ZSTD Parquet)
Gold is fully rebuilt on every run. That takes seconds at this scale, and it avoids the complexity of incremental windowed statistics.

1. `gold_hourly_metrics`: hour × agent × model. Stores **counts and sums** (`n_spans`, `n_errors`, tokens, cost) so the UI can re-aggregate them correctly, plus p50/p95/p99 duration **for display at that exact grain only**.
2. `gold_traces_summary`: one row per trace.
   - **Identity and timing:** agent, start time, duration.
   - **Counts and cost:** total cost, span count, LLM/tool call counts, retry count, `unpriced_spans`.
   - **Outcome:** final status, `models_used` (a LIST column for model filtering), `is_complete` (root span arrived), `is_runaway_loop`.
3. `gold_trace_spans`: every span of a selected set of traces, with payloads truncated to 2 KB *after* redaction. It adds `trace_offset_ms`, computed relative to `min(start_time)` of the trace. The set is the union of:
   - the ~1,000 most recent complete traces (only about 12 h of data at 2,000 traces/day), and
   - **every trace referenced by `gold_anomalies`** (example traces, runaway loops, cost outliers), so anomaly links in any part of the 30 days always open a waterfall.

   `gold_traces_summary` gets a `has_span_details` boolean. The UI shows "span details not retained for this trace" instead of an empty waterfall.
4. `gold_tool_reliability`: tool × day. Holds calls, errors, timeouts, p95 duration, and average attempts.
5. `gold_anomalies`: two detector types.
   - **Statistical:** built on `int_agent_hourly` (agent × hour, trace-level metrics: p95 trace duration, error rate, cost per trace).
     - Each value gets a robust modified Z-score, `0.6745·(x − median) / MAD` (DuckDB `median()` and `mad()` as window functions).
     - The window is `RANGE BETWEEN INTERVAL 24 HOURS PRECEDING AND INTERVAL 1 HOUR PRECEDING`, which excludes the current hour.
     - A value is flagged when `|z| > 3.5`. Scoring only happens when the current hour has **≥ 10 traces** and the window has **≥ 12 prior hours**.
     - **MAD floor:** the score divides by `GREATEST(mad, floor)`, with a floor per metric: error rate `0.02`, p95 duration `5%` of the window median, cost per trace `5%` of the window median.
     - **Absolute rule, alongside the Z-score:** an error rate more than **5 percentage points** above the window median is always flagged.
     - Why both rules: healthy agents usually sit at a 0% error rate, which makes both median and MAD equal to 0. Without them, a jump from 0% to 35% would be divided by zero or skipped. This was confirmed on DuckDB 2.0.1.
     - Metric columns are cast to `DOUBLE` before windowing, because DuckDB returns `DECIMAL` for decimal literals.
   - **Rule-based:**
     - *Runaway loop:* the same `tool_name` is called ≥ 5 times under one parent span.
     - *Cost outlier:* trace cost above that agent's p99 over 30 days.
6. `manifest.json` (not a table): `generated_at`, `data_through` (the maximum `end_time`), git SHA, row counts, file sizes, and **content-hashed filenames**.

**Rule for percentiles:** never average or sum percentiles across groups.
- Overview percentile KPIs are computed in the browser from `gold_traces_summary` rows (`quantile_cont`).
- Hourly p95 lines are shown only at their stored grain.
- Rates are always computed as `sum(n_errors) / sum(n)`.

### Pipeline observability & reconciliation
- `ops_pipeline_runs`: run_id, mode, per-stage rows in/out, DLQ count, Bronze duplicates removed, duration. It is exported and shown in a "Pipeline Health" panel.
- **Reconciliation invariants**, asserted in CI against the simulator's ground-truth labels:
  - Gateway `accepted` total equals the Bronze row count (exactly-once commit).
  - Distinct `event_id`s in Silver equal the unique valid events generated.
  - DLQ record count equals the expected DLQ records. A non-JSON body is **one** DLQ record, not one per event.
  - Incremental Silver equals full-refresh Silver.

---

## 7. Stage-by-Stage Implementation Plan

**Total: ~8 weeks (~40 working days).** The plan builds a **walking skeleton by Day 6** (every layer working end-to-end in its thinnest form) and deepens each layer afterwards.

### Stage 0: Environment, Infra & Integration Spike (Days 1–3)
**Goal:** Reproducible environment, and the riskiest integrations proven to work.
- [x] WSL2 setup, repo outside OneDrive, `.gitattributes`, uv workspace, ruff, mypy, pytest, pre-commit, pnpm.
- [x] `infra/docker-compose.yml`:
  - **SeaweedFS** (S3 API on `:8333`) and `storage-init` (aws-cli creates buckets, idempotent).
  - **Postgres** and **Lakekeeper**.
  - `lakekeeper-init`: bootstraps Lakekeeper and creates the warehouse with an S3-compatible storage profile (explicit endpoint, path-style access, region set). It treats "already exists" as success so re-runs are safe.
  - A healthcheck for every service, with `depends_on: condition: service_healthy`.
- [x] **Spike (time-box: 1.5 days; Lakekeeper wiring ≤ 0.5 day):**
  1. PyIceberg writes and reads a 1,000-row table **from the WSL host** in both Full and Lite modes.
  2. Watch for the **host vs container endpoint problem**: the warehouse endpoint is configured as `http://seaweedfs:8333`, which the host cannot resolve. Choose a fix and document it: a hosts-file entry `127.0.0.1 seaweedfs`, or running pipeline commands in a tools container.
  3. Check credential handling: with credential vending/STS disabled, do clients use static keys or remote signing? Confirm PyIceberg can write either way.
  4. Run `update_schema()` (add a column) and confirm old rows read as null.
  5. Load Bronze into DuckDB with the PyIceberg loader. Optionally try DuckDB `ATTACH ... (TYPE iceberg)` for ad-hoc queries.
  6. **Fallbacks:**
     - If Lakekeeper fights you past the time-box: use `apache/iceberg-rest-fixture` with JDBC (Postgres) persistence.
     - If SeaweedFS misbehaves: use RustFS (Apache-2.0, MinIO-compatible).
  7. Write `docs/versions.md`.
- [x] **Verification:** `make up` reports all services healthy; `aws s3 ls --endpoint-url ...` shows the buckets; the spike script passes in both modes.

### Stage 1: Walking Skeleton (Days 4–6)
**Goal:** One span travels the entire path to a public URL. (Lite mode is fine here; Full-mode wiring is finished in Stage 3.)
- [x] Minimal contract → minimal SDK (synchronous POST) → `/v1/traces/batch` → landing → `commit-once` → loader → one dbt model → one Parquet export → a Next.js page showing **one KPI computed by DuckDB-WASM**.
- [x] Handle these DuckDB-WASM and static-export issues **now**, not in Stage 6:
  - **Client-only loading:** load DuckDB-WASM client-side only (`"use client"`, dynamic import, nothing at SSR or build time).
  - **Bundles:** use `selectBundle` with the jsDelivr bundles. It automatically picks the single-threaded `eh` bundle when the page isn't cross-origin isolated. Never depend on the multi-threaded `coi` bundle: it needs COOP/COEP response headers, which static export doesn't apply and GitHub Pages can't set.
  - **Absolute file URLs:** resolve every data URL against `window.location.origin` before calling `registerFileURL`. The worker runs from a blob URL, so relative paths won't resolve.
  - **Arrow value conversion** (`lib/arrow.ts`): `BIGINT` comes back as JS `BigInt`, which breaks `JSON.stringify` and charting libraries, so convert it (or `CAST` in SQL). Normalize timestamps and LIST values in the same place.
- [x] Vercel project setup:
  - Root directory `apps/web`.
  - `vercel.json` disables Git auto-deploys. Otherwise every push would trigger a Vercel build with an empty `public/data/` and publish a broken site.
  - Deploy with `vercel pull --yes --environment=production` → `vercel build --prod` → `vercel deploy --prebuilt --prod`, using the `VERCEL_TOKEN`, `VERCEL_ORG_ID`, and `VERCEL_PROJECT_ID` secrets.
- [x] Bare `ci.yml` (ruff, pytest, `pnpm build`).
- [x] **Verification:** the public Vercel URL shows a number computed from a span you emitted locally.

### Stage 2: SDK & Synthetic Simulator (Days 7–11)
**Goal:** A producer that never hurts the host app, and realistic, messy, *reproducible* traffic.
- [x] `exporter.py`: a background daemon thread, so it works in both sync and async apps (a bare `asyncio.Queue` only works inside a running event loop).
  - **Queue:** `collections.deque(maxlen=10_000)` with a lock and condition variable. When full, the oldest event is dropped automatically, and `dropped_events_total` is incremented. It never blocks and never raises into user code.
  - **Flushing:** every `N` events or `T` seconds; `flush(timeout)`/`shutdown()` plus an `atexit` hook.
  - **Fork safety:** `os.register_at_fork(after_in_child=...)` restarts the exporter thread in child processes (gunicorn, multiprocessing).
  - **Transport:** gzip, Bearer API key, and full-jitter exponential backoff on 5xx/429/connection errors that honors `Retry-After`. Retrying is safe because `event_id` is idempotent.
- [x] `tracing.py`: decorators and context managers for sync and async functions.
  - **Propagation:** `contextvars` carries trace context. It propagates automatically across `asyncio` tasks. It does **not** propagate into `ThreadPoolExecutor`, so provide `tracevault.wrap(fn)` (`copy_context().run`) and test both cases.
  - **Errors:** an exception sets `status=ERROR` plus `error_type`/`error_message`, then is re-raised unchanged.
- [x] Simulator (`packages/simulator`):
  - **No decorators, no sleeping.** It builds span events directly with synthetic, back-dated timestamps.
  - Sends via the SDK exporter (`--mode http`) or calls `process_batch()` directly (`--mode direct`).
  - **Deterministic:** the seed comes from `sha256(date)`. Python's built-in `hash()` is randomized per process, so it can't be used. All IDs come from the seeded RNG. The same date always produces byte-identical events.
  - **Volume:** ~2,000 traces/day over 4 agents (≈420k spans per 30 days), with a diurnal curve (night ≈ ¼ of peak) and weekday/weekend variation. Most agent-hours get ≥ 10 traces, which the anomaly detector needs. Gold stays far under budget because its size is driven by aggregation, not raw volume.
  - **Chaos injection, with a ground-truth label written for every injected fault:**
    - 3% duplicate re-sends (same `event_id`)
    - 1% invalid events (wrong types, missing fields, unknown fields) plus occasional non-JSON bodies
    - synthetic PII in prompts
    - incident windows (~2/week) with latency ×3–5, error and `TIMEOUT` spikes, and runaway tool loops (5–8 calls)

    Rate limits and timeouts are recorded as **span data** (`error_type=RateLimitError`) and never actually happen against the gateway.
- [x] Tests: unit tests plus **Hypothesis** properties (the exporter never duplicates within a process and only drops when full; generated trees are always valid DAGs with consistent timestamps).
- [x] **Verification:** `sim --start 2026-01-15 --end 2026-01-15 --dry-run` run twice produces identical output hashes.

### Stage 3: Ingestion Gateway, Committer & Bronze (Days 12–17)
**Goal:** Safe ingest with explicit, tested delivery semantics.
- [ ] `processing.py` `process_batch(raw: bytes) -> BatchResult` is shared by the HTTP path and the direct path, so the daily refresh exercises the same validation code as production.
- [ ] `app.py` (one uvicorn worker; async handlers; blocking storage I/O moved to the thread pool):
  - **Limits:** Bearer auth, 5 MB compressed body, **20 MB decompressed cap** (protection against gzip bombs), ≤ 1,000 events per batch.
  - **Gzip decoding** in middleware, since FastAPI doesn't decode gzip request bodies on its own.
  - **Per-event validation:** returns `202 {accepted, rejected:[{index, error}]}`. One bad event never drops the batch.
  - **Durability:** valid events are written to landing **before** the response, and invalid events go to the DLQ.
  - **Backpressure:**
    - `429` + `Retry-After` when the `pending/` backlog (count or age, cached for 5 s) passes a threshold.
    - `503` if the landing write fails.
- [ ] `committer.py`: the single-instance lock, cycle, `committed_at` rule, `pending/`→`processed/` move, and crash recovery described in §2; `/metrics` on `:9101`.
- [ ] `maintenance.py`:
  - **Snapshot expiry** (> 7 days) and **small-file compaction**. Check what the pinned PyIceberg version supports; if needed, fall back to an `overwrite` rewrite of each partition.
  - **30-day retention** on Bronze (`table.delete(...)`), landing `processed/`, the DLQ, and the raw mirror.
- [ ] `/health` checks the catalog and object store. `/metrics` uses `prometheus-client`:
  - Gateway: `events_accepted_total`, `events_rejected_total`, `dlq_records_total`
  - Committer: `committer_backlog_files`, `iceberg_commit_duration_seconds` (histogram)
- [ ] CLI commands: `migrate`, `commit-once`, `replay-dlq` (inspect, fix, re-submit), and `backfill` (re-commit from `processed/`, deduplicated via `landing_file`).
- [ ] **Tests:**
  - corrupt / oversized / gzip-bomb / unauthorized requests
  - 429 backpressure
  - **two committers running at once** (the second must exit)
  - **crash recovery** (kill the committer after the Iceberg append but before the move → restart → Bronze row count unchanged, file moved)
  - Lite-mode integration tests in `ci.yml`; Full-mode tests in `full-mode-integration.yml`
- [ ] **Verification:** in Full mode, simulator → gateway → committer → data in SeaweedFS and Lakekeeper → reconciliation counts match.

### Stage 4: Loader, Medallion Transformations & Data Quality (Days 18–22)
**Goal:** Clean, tested, contracted marts.
- [ ] `loader`: PyIceberg scan with `row_filter=committed_at > watermark`, streamed through `to_arrow_batch_reader()` into `raw.bronze_spans` (never materializing the whole table in memory). `--full` reloads everything.
- [ ] dbt project (`full` and `lite` targets); `dbt source freshness` on the mirror.
- [ ] `model_pricing.csv`:
  - Columns: `provider, model_name, valid_from, valid_to, input_per_1m, output_per_1m, cached_input_per_1m`.
  - Contents: **current-generation models at build time**, plus at least one historical price change.
  - Tests: no overlapping validity ranges per model; the pricing join never multiplies rows (Silver row count = distinct `event_id` count).
- [ ] Silver, intermediate (`int_agent_hourly`), and Gold models as specified in §6.
- [ ] **Tests:**
  - Generic: `unique`, `not_null`, `accepted_values`, `relationships`.
  - Rows: `end_time >= start_time`, `cached_input_tokens <= input_tokens`, `reasoning_tokens <= output_tokens`, `estimated_cost_usd >= 0` (when not null).
  - Trace structure: every non-root `parent_span_id` exists in the same trace (only for complete traces).
  - **dbt unit tests:** dedup and anti-join, PII regexes, the pricing join (including a price change and an unpriced model), and modified Z-scores including the `MAD = 0` and low-sample cases.
- [ ] **Incremental correctness test** (pytest-driven):
  1. Load days 1–2 and run `dbt build`.
  2. Load day 3 plus a late-arriving day-1 span and a duplicate of an already-loaded event, then run `dbt build` again.
  3. Assert that the incremental Silver equals a `--full-refresh` Silver row-for-row, and that Gold matches as well.
- [ ] **Anomaly quality test:** on a seeded 14-day fixture, the detector catches **≥ 80% of the injected incidents**, with **≤ 2 false positives per agent-week**.
- [ ] `sqlfluff` (dbt templater, DuckDB dialect).
- [ ] **Verification:** `dbt build` passes completely, and every reconciliation invariant holds.

### Stage 5: Orchestration, Export & Automation (Days 23–26)
**Goal:** One pipeline definition that runs the same way locally and in CI.
- [ ] Dagster (`packages/pipeline`), mode-aware:
  - **Full mode:** Bronze is an *observable source asset*. The committer service owns writes, and Dagster never runs `commit-once`. Assets: `bronze_mirror` → dbt assets (**dagster-dbt**) → `gold_export` → `ops_pipeline_runs`, plus a daily `iceberg_maintenance` asset.
  - **Lite mode:** `migrations` → `simulated_landing` (direct mode, 30-day window, **generated and landed one day at a time** so memory stays flat) → `bronze_commit` (`commit-drain`, which takes the same lock) → the same downstream assets.
- [ ] `export_wasm.py`: DuckDB `COPY ... (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 50000)`, content-hashed names, `manifest.json`. It **fails the run if the total exceeds 15 MB**. Logs sizes and compression ratios.
- [ ] `ci.yml` (every PR, Lite mode, target < 10 min):
  - ruff, mypy, pytest, sqlfluff, web typecheck and lint.
  - **End-to-end run:**
    1. Start the gateway (uvicorn in the background).
    2. Simulate 200 traces **over HTTP**.
    3. `commit-once` → loader → `dbt build` → export → reconciliation asserts.
    4. `next build` with that data, then serve `out/` and run Playwright.
- [ ] `full-mode-integration.yml` (nightly + manual): docker compose up, then the Full-mode test suite.
- [ ] `daily-refresh.yml` (cron + `workflow_dispatch`):
  1. `dagster asset materialize` in Lite mode over **the 30 complete UTC days ending yesterday**, using the **direct path** (no HTTP; target total runtime ≈ 3–5 min).
  2. Copy the exports into `apps/web/public/data/`.
  3. `vercel pull` → `vercel build --prod` → `vercel deploy --prebuilt --prod`.

  History is regenerated deterministically on each run, so no persistent storage is needed (ADR-005).
  - ⚠️ GitHub **disables scheduled workflows after 60 days without repository activity**. Record this in the runbook, and add a monthly keep-alive or re-enable step.
- [ ] **Verification:** Gold < 15 MB in total, readable by the DuckDB CLI; manifest row counts match the dbt results.

### Stage 6: Zero-Cost Interactive Web UI (Days 27–34)
**Goal:** A recruiter-ready observability dashboard in your palette.
- [ ] Next.js `output: 'export'` (fully static, so it can also be hosted on GitHub Pages or Cloudflare Pages). **Tailwind v4** theme tokens go in CSS via `@theme` (`--color-obsidian`, `--color-eggplant`, `--color-plum`, `--color-plum-light`, `--color-orchid`, plus the semantic tokens).
- [ ] Static-export rules:
  - **No dynamic route segments for data.** Use `/traces?id=<trace_id>`, not `/traces/[id]`, because static export can't pre-generate unknown IDs.
  - Components that use `useSearchParams` are wrapped in `<Suspense>`, otherwise the static build fails.
  - **Time is relative to `manifest.data_through`, not the wall clock.** "Last 24 h" means the last 24 h of the dataset, so the views never look empty.
- [ ] `lib/duckdb.ts`: a singleton that reads `manifest.json` and registers the hashed files as views with stable names (`hourly_metrics`, `traces`, `trace_spans`, `tool_reliability`, `anomalies`, `pipeline_runs`). It shows skeleton loaders during the WASM cold start and a "query took X ms" badge.
- [ ] **5 views:**
  1. **Overview:**
     - KPI cards: traces, spend, p95 trace duration, error rate (percentiles computed from trace rows).
     - Cost and latency time series (Recharts).
     - Filters for date range, agent, and model (model filtering uses `list_contains(models_used, ...)`), all **kept in the URL**.
  2. **Trace Explorer & Waterfall:** a virtualized trace table. The waterfall is built from `trace_offset_ms`/`duration_ms` and shows nesting, retry siblings, and status colors with icons. A side panel shows the redacted payload: pretty-printed JSON when it parses, raw text with a "truncated" tag when it doesn't.
  3. **Anomaly & Incident Feed:** statistical and rule-based anomalies with Z-score severity badges, each linked to an example trace.
  4. **Tool Reliability:** per-tool error and timeout rate, p95 duration, average attempts.
  5. **SQL Playground:** CodeMirror 6 (`@codemirror/lang-sql`), 4–5 sample queries, a schema sidebar listing the views, results capped at 1,000 displayed rows, and an error display.
- [ ] Freshness badge ("data through <date> · refreshed X h ago") and a Pipeline Health panel.
- [ ] Finalize the categorical palette (validated for color-vision deficiency); keyboard navigation; visible focus rings.
- [ ] **Verification:**
  - Incognito check on the live URL: cold start and warm query times measured and recorded; responsive layout; zero console errors.
  - Lighthouse accessibility ≥ 95.
  - Playwright passes in CI.

### Stage 7: Benchmarks, ADRs & Polish (Days 35–40)
**Goal:** A standout portfolio piece with **measured** claims only.
- [ ] `bench/` (record hardware and environment; note that WSL2/Docker on Windows affects I/O numbers):
  - Gateway throughput and p99 latency; committer throughput.
  - Storage: raw JSON vs landing JSONL.gz vs Iceberg Parquet vs Gold ZSTD.
  - DuckDB-WASM cold start vs warm p50/p95 for the sample queries.
- [ ] ADRs (one page each: context, decision, alternatives, consequences):
  - **001** Iceberg for Bronze (schema evolution demonstrated, time travel, ACID appends)
  - **002** DuckDB-WASM serving instead of a hosted database
  - **003** Catalog & object store (Lakekeeper/REST vs SqlCatalog; SeaweedFS after MinIO's archival)
  - **004** Landing zone, single committer, exactly-once into Bronze
  - **005** Deterministic synthetic demo data
  - **006** Silver/Gold in DuckDB, plus a PyIceberg loader instead of a dbt Iceberg integration
- [ ] `docs/runbook.md`; a 60-second GIF at the top of the README; CI badges; a "Run locally in 60 seconds" section; a "How this compares to Langfuse/Phoenix" section; a screenshot of the Dagster asset lineage.

### MVP Cut Line (if you fall behind)
Cut these, in this order:
1. Tool Reliability view
2. Dagster (keep a plain Python pipeline CLI that both the Makefile and Actions call)
3. Full mode / Lakekeeper (ship Lite only and document it in ADR-003)
4. The schema-evolution demo

**Never cut:** the walking skeleton, landing + committer semantics, DLQ, dedup, the reconciliation tests, the waterfall, or the SQL playground.

### Stretch Goals (after v1 ships)
- **OTLP/HTTP endpoint** that maps OTel GenAI spans to the Bronze schema.
- **Real traces mode:** a small real agent on a **local model via Ollama** ($0).
- LLM-specific marts: cost per *successful* task, token efficiency, step-count distribution.

---

## 8. Risks & Mitigations

| Risk | Impact | Mitigation |
| :--- | :--- | :--- |
| MinIO archived, no official images | Infra won't start, or runs unpatched software | Use SeaweedFS (Apache-2.0), with RustFS as fallback; pin image tags; ADR-003. |
| Iceberg integrations change fast (dbt v2 `catalogs.yml`, DuckDB 2.0 option renames) | Breakage when versions change | The PyIceberg loader avoids depending on them; versions pinned in `docs/versions.md`. |
| Lakekeeper bootstrap, credential, or endpoint wiring | Stage 0 overruns | 0.5-day time-box → `iceberg-rest-fixture` + JDBC; Lite mode needs neither. |
| Host vs container S3 endpoint mismatch | Clients can't reach data files | Resolved and documented during the spike (hosts entry or tools container). |
| Concurrent committers / out-of-order uploads | Duplicate or lost data | Lock + file-based tracking + crash-recovery check; dedicated tests. |
| Windows/OneDrive file sync, CRLF, DuckDB locks | Odd, hard-to-reproduce failures | WSL2, repo outside OneDrive, `.gitattributes`, rules for opening the DuckDB file. |
| DuckDB-WASM in static export (bundles, URLs, BigInt) | Blank or broken UI | Solved in Stage 1, with a Playwright test. |
| Vercel Git auto-deploy builds without data | Broken production site | `git.deploymentEnabled: false`; CLI-only deploys. |
| GitHub cron disabled after 60 days | Demo goes stale | Keep-alive, runbook note, freshness badge makes staleness visible. |
| Scope (8 weeks) | Never ships | Walking skeleton first, MVP cut line, stretch goals parked. |
| Inflated resume numbers | Credibility in interviews | Only numbers produced by `bench/`, with the environment noted. |

---

## 9. Definition of Done (v1)

- [ ] The public Vercel URL loads all 5 views with zero console errors, and the data is less than 48 h old.
- [ ] `make up && make sim` works on a clean WSL2/Linux/macOS machine with Docker, `uv`, `pnpm`, and `make` installed.
- [ ] CI is green: unit, property, dbt, incremental-equivalence, reconciliation, and Playwright tests. The nightly Full-mode job is green.
- [ ] README has the GIF, architecture diagram, measured benchmark table, Dagster lineage screenshot, and links to all 6 ADRs.

---

## 10. Resume Bullet Points (Template; fill in only measured numbers)

- *Engineered an end-to-end AI-agent telemetry lakehouse (**FastAPI, Apache Iceberg, DuckDB, dbt, Dagster**) with an OpenTelemetry-aligned Python SDK, a durable landing zone, and a crash-safe single committer, giving **exactly-once Bronze ingestion** at **X,000 spans/s**, a Dead-Letter Queue, and automated PII redaction.*
- *Built a **$0-cost static observability UI** (**Next.js, DuckDB-WASM**) that queries ZSTD-compressed Gold Parquet in the browser, cutting storage by **XX%** vs raw JSON, with **p95 warm queries of Y ms**.*
- *Implemented CI data-quality gates (**GitHub Actions, pytest/Hypothesis, dbt tests & contracts, Playwright**) including incremental-vs-full-refresh equivalence and ground-truth reconciliation, plus robust (median/MAD) anomaly detection with **≥ 80% recall** on injected incidents.*

---

## Appendix: Revision History

**v2 (review of v1):** landing zone; Lite/Full modes; seeded 30-day demo data with `vercel deploy --prebuilt` instead of committing Parquet; `start_time`/`end_time` and OTel naming; `attempt` replaces the `RETRY` status; background-thread SDK; effective-dated pricing; robust anomalies; a concrete role for Dagster; ingestion hardening; Tailwind v4 / static export; palette contrast fixes; walking skeleton, risks, Definition of Done.

**v3 (full audit + external review):**
1. **MinIO → SeaweedFS.** MinIO's community edition has no official images and is archived.
2. **Committer tracks files instead of a watermark** (`pending/` → `processed/`), so out-of-order uploads are never skipped. Crash recovery via `landing_file` gives exactly-once into Bronze.
3. **New `committed_at` column** (strictly increasing) is the incremental watermark. An `ingested_at` watermark could skip late-committed rows.
4. **Committer lock**, and Dagster never runs a second committer in Full mode.
5. **PyIceberg loader into a DuckDB mirror** replaces the fragile dbt/DuckDB Iceberg integration. Lite mode needs this, because DuckDB can't attach a SQLite catalog.
6. **New table** documenting where each layer lives; ADR-006.
7. **Incremental-equivalence test and anomaly recall/precision test** added.
8. **Daily refresh uses the direct path at ~2,000 traces/day** (not 250–400), so the anomaly detector gets enough samples.
9. **Simulator determinism:** `sha256` seed (not `hash()`), seeded IDs, synthetic timestamps with no sleeping.
10. **SDK details:** `deque(maxlen)` for drop-oldest, thread-pool context propagation, fork safety, `perf_counter` durations.
11. **Ingestion details:** gzip-bomb cap, single worker, atomic local writes, the meaning of a DLQ record defined.
12. **Data semantics:** cached and reasoning tokens defined as subsets; non-LLM cost = 0, unpriced = NULL; pricing overlap and row-multiplication tests; RE2 regex limits; truncated-JSON handling; percentiles never averaged; `models_used` for filtering; `is_complete` traces.
13. **Anomaly edge cases:** `MAD = 0`, minimum-sample rules, window excludes the current hour.
14. **Frontend:** `selectBundle`/`eh` bundle, absolute URLs for `registerFileURL`, BigInt conversion, no dynamic routes, `Suspense` around `useSearchParams`, time relative to `data_through`.
15. **Vercel:** Git auto-deploy disabled; correct `pull` → `build` → `deploy --prebuilt` sequence and secrets.
16. **Developer environment:** WSL2, repo outside OneDrive, `.gitattributes`, pinned versions, DuckDB lock rules.
17. **CI split:** fast Lite-mode PR CI plus a nightly Full-mode integration job.
18. **Timeline** adjusted to ~8 weeks / 40 days.

**v3.1 (implementation notes, from external review; no redesign):**
1. `trace_offset_ms` moved from incremental Silver to Gold. Silver derives only values that depend on the row itself.
2. Anomaly MAD floor plus an absolute error-rate rule, because a 0% baseline makes MAD = 0. Window frames verified on DuckDB 2.0.1.
3. `gold_trace_spans` now also includes every trace an anomaly refers to; `has_span_details` added to the trace summary.
4. Committer capped at 50k events per cycle with streamed appends; `commit-drain` added for Lite mode. The simulator lands one day at a time, and the loader streams record batches.
