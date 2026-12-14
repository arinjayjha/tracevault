SHELL := /bin/bash
COMPOSE := docker compose --env-file infra/.env -f infra/docker-compose.yml
UV := uv

# Lite mode defaults (override on the command line for Full mode later).
export TRACEVAULT_MODE ?= lite
export TRACEVAULT_DATA_DIR ?= $(CURDIR)/.data
export TRACEVAULT_DUCKDB_PATH ?= $(TRACEVAULT_DATA_DIR)/warehouse.duckdb
GATEWAY_PORT ?= 8000
# dbt >= 1.12 only accepts these flags after the subcommand: `dbt build $(DBT_ARGS)`
DBT_ARGS := --project-dir packages/transform --profiles-dir packages/transform
WEB_DATA ?= apps/web/public/data
export TRACEVAULT_EXPORT_DIR ?= $(abspath $(WEB_DATA))
export DAGSTER_HOME ?= $(TRACEVAULT_DATA_DIR)/dagster

.PHONY: help up down nuke ps logs check-hosts spike-lite spike-full spike lint sql-lint typecheck fmt test test-full maintain \
	migrate gateway emit commit load dbt reconcile export e2e skeleton refresh orchestrate clean-data \
	web-install web-data web-dev web-build web-test ci deploy web-test-live sim sim-check demo-data

help: ## List targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

infra/.env:
	cp infra/.env.example infra/.env

up: infra/.env ## Start Full Mode infra and wait until healthy + initialized
	@# bronze-migrate, gateway and committer share one image: build it once (parallel builds of
	@# the same tag collide with "image already exists"), then start without rebuilding.
	$(COMPOSE) build bronze-migrate
	$(COMPOSE) up -d
	@# `up --wait` treats finished one-shot init jobs as failures, so wait on each one explicitly
	@# (storage-init must already have succeeded, because lakekeeper-init depends on it).
	@for job in lakekeeper-init bronze-migrate; do \
	  code=$$(docker wait $$($(COMPOSE) ps -a -q $$job)); \
	  if [ "$$code" != "0" ]; then $(COMPOSE) logs $$job; echo "$$job failed (exit $$code)"; exit 1; fi; \
	done
	@for i in $$(seq 1 60); do \
	  curl -fsS http://localhost:8000/health >/dev/null 2>&1 && break; \
	  if [ $$i = 60 ]; then $(COMPOSE) logs gateway; echo "gateway not healthy"; exit 1; fi; sleep 2; \
	done
	@echo "Gateway: http://localhost:8000 | Committer metrics: http://localhost:9101/metrics"
	@echo "S3: http://localhost:8333 | Filer UI: http://localhost:8888 | Lakekeeper UI: http://localhost:8181/ui"

down: ## Stop infra (keeps data volumes)
	$(COMPOSE) down

nuke: ## Stop infra AND delete all data volumes
	$(COMPOSE) down -v

ps: ## Show service status
	$(COMPOSE) ps -a

logs: ## Tail logs (make logs s=lakekeeper)
	$(COMPOSE) logs -f $(s)

spike-lite: ## Stage 0 spike: PyIceberg + DuckDB in Lite mode (no Docker)
	$(UV) run spike/iceberg_spike.py --mode lite

check-hosts: ## Verify `seaweedfs` resolves to 127.0.0.1 on this host (needed by Full Mode clients)
	@getent hosts seaweedfs | grep -q '^127\.0\.0\.1' || { \
	  echo "ERROR: 'seaweedfs' does not resolve to 127.0.0.1 on this machine."; \
	  echo "Fix (WSL): see 'Full Mode host setup' in README.md"; exit 1; }

spike-full: infra/.env check-hosts ## Stage 0 spike against Full Mode (run `make up` first)
	set -a; source infra/.env; set +a; $(UV) run spike/iceberg_spike.py --mode full

spike: spike-lite spike-full ## Run both spike modes

lint: ## Ruff lint + format check, sqlfluff over the dbt project
	$(UV) run ruff check .
	$(UV) run ruff format --check .
	$(MAKE) --no-print-directory sql-lint

sql-lint: ## sqlfluff (dbt templater, DuckDB dialect) over models, tests and macros
	@# The dbt templater opens a DuckDB connection to compile: give it a throwaway file, never
	@# the warehouse (which may not exist yet, or may be in use).
	@tmp=$$(mktemp -d); cd packages/transform && \
	  TRACEVAULT_DUCKDB_PATH=$$tmp/lint.duckdb $(UV) run sqlfluff lint models tests macros; \
	  status=$$?; rm -r "$$tmp"; exit $$status

typecheck: ## mypy --strict over all Python packages (tests relaxed in pyproject.toml)
	$(UV) run mypy packages

fmt: ## Auto-format
	$(UV) run ruff format .
	$(UV) run ruff check --fix .

test: ## Run Python tests (Lite mode; Full-mode tests excluded)
	$(UV) run pytest

test-full: infra/.env check-hosts ## Full-mode integration tests against the Docker stack (run `make up` first)
	set -a; source infra/.env; set +a; TRACEVAULT_FULL_TESTS=1 $(UV) run pytest -m full -p no:randomly -v

maintain: ## Retention, compaction and snapshot expiry (Bronze, landing, DLQ, DuckDB mirror)
	$(UV) run tracevault-ingest maintain

# ---------------------------------------------------------------- pipeline (walking skeleton)

migrate: ## Create/upgrade the Bronze Iceberg table
	$(UV) run tracevault-lakehouse migrate

gateway: ## Run the ingestion gateway in the foreground (port $(GATEWAY_PORT))
	$(UV) run uvicorn tracevault_ingest.app:app --port $(GATEWAY_PORT)

emit: ## Send one demo trace to a running gateway
	$(UV) run python -m tracevault_sdk.examples.hello_trace --endpoint http://localhost:$(GATEWAY_PORT)

commit: ## Commit everything in landing/pending to Iceberg
	$(UV) run tracevault-ingest commit-drain

load: ## Mirror new Bronze rows into DuckDB
	$(UV) run tracevault-lakehouse load

dbt: ## Mirror freshness check, then dbt build (seeds, models, unit + data tests)
	$(UV) run dbt source freshness $(DBT_ARGS)
	$(UV) run dbt build $(DBT_ARGS)

reconcile: ## Check counts against the simulator's ground-truth labels (after a simulated run)
	$(UV) run tracevault-pipeline reconcile

export: ## Export Gold to content-hashed ZSTD Parquet + manifest for the web app
	$(UV) run tracevault-pipeline export --out $(WEB_DATA)

E2E_TRACES ?= 200

e2e: migrate ## CI end-to-end: gateway + E2E_TRACES traces over HTTP -> commit-once -> load -> dbt -> reconcile -> export
	@set -e; \
	$(UV) run uvicorn tracevault_ingest.app:app --port $(GATEWAY_PORT) --log-level warning & pid=$$!; \
	trap "kill $$pid 2>/dev/null" EXIT; \
	for i in $$(seq 1 50); do curl -sf localhost:$(GATEWAY_PORT)/health >/dev/null && break; sleep 0.2; done; \
	$(UV) run tracevault-sim --days 1 --traces-per-day $(E2E_TRACES) --mode http \
	  --endpoint http://localhost:$(GATEWAY_PORT) --api-key dev-key
	$(UV) run tracevault-ingest commit-once
	@# load -> dbt (freshness + build) -> ops.pipeline_runs -> export, the same steps as Dagster
	$(UV) run tracevault-pipeline run --export-dir $(WEB_DATA)
	$(MAKE) --no-print-directory reconcile

skeleton: migrate ## Walking skeleton: gateway -> one SDK trace -> commit -> load -> dbt -> export
	@set -e; \
	$(UV) run uvicorn tracevault_ingest.app:app --port $(GATEWAY_PORT) --log-level warning & pid=$$!; \
	trap "kill $$pid 2>/dev/null" EXIT; \
	for i in $$(seq 1 50); do curl -sf localhost:$(GATEWAY_PORT)/health >/dev/null && break; sleep 0.2; done; \
	$(MAKE) --no-print-directory emit
	$(MAKE) --no-print-directory commit load dbt export

# ---------------------------------------------------------------- orchestration (Stage 5)
# One Dagster asset graph for both modes (packages/pipeline); `tracevault-pipeline run` is the
# same steps without Dagster.

refresh: ## Dagster: materialize everything up to gold_export (Lite: simulates SIM_DAYS days first)
	@mkdir -p $(DAGSTER_HOME)
	TRACEVAULT_SIM_DAYS=$(SIM_DAYS) $(UV) run dagster asset materialize \
	  -m tracevault_pipeline.definitions --select '*gold_export'

orchestrate: ## Dagster UI (dagster dev) on http://localhost:3000 with this mode's asset graph
	@mkdir -p $(DAGSTER_HOME)
	TRACEVAULT_SIM_DAYS=$(SIM_DAYS) $(UV) run dagster dev -m tracevault_pipeline.definitions

# ---------------------------------------------------------------- simulator (Stage 2)
SIM_DAYS ?= 30

sim: ## Simulate SIM_DAYS days of traffic ending yesterday (UTC) into landing (direct mode)
	$(UV) run tracevault-sim --days $(SIM_DAYS)

sim-check: ## Stage 2 check: two dry runs of one day, in different processes, hash identically
	@a=$$(PYTHONHASHSEED=1 $(UV) run tracevault-sim --start 2026-01-15 --dry-run | tail -1); \
	b=$$(PYTHONHASHSEED=2 $(UV) run tracevault-sim --start 2026-01-15 --dry-run | tail -1); \
	echo "$$a"; if [ "$$a" = "$$b" ]; then echo "deterministic: OK"; else echo "MISMATCH: $$b"; exit 1; fi

demo-data: clean-data ## Dagster Lite refresh over SIM_DAYS simulated days, reconciled -> apps/web/public/data
	$(MAKE) --no-print-directory refresh reconcile

clean-data: ## Delete ALL local Lite-mode data (.data/) and web exports
	rm -rf $(TRACEVAULT_DATA_DIR) $(WEB_DATA)

# ---------------------------------------------------------------- web

web-install: ## Install web dependencies (+ Playwright Chromium)
	cd apps/web && pnpm install --frozen-lockfile && pnpm exec playwright install chromium

web-data: clean-data e2e ## Fresh CI-sized Lite run over HTTP -> apps/web/public/data

web-dev: ## Next.js dev server
	cd apps/web && pnpm dev

web-build: ## Lint, typecheck and build the static site (needs public/data)
	@test -f $(WEB_DATA)/manifest.json || { echo "No data: run 'make web-data' first"; exit 1; }
	@# typecheck = `next typegen && tsc`: LayoutProps & co. are generated types (absent on a clean checkout)
	cd apps/web && pnpm lint && pnpm typecheck && pnpm build

web-test: ## Playwright smoke test against the static build
	cd apps/web && pnpm exec playwright test

ci: lint typecheck test web-data web-build web-test ## Run the same steps as .github/workflows/ci.yml

# Git auto-deploys are disabled (apps/web/vercel.json): production deploys always come from a
# local/CI prebuilt output that includes public/data.
# CI passes VERCEL="npx --yes vercel@<pinned>" and VERCEL_TOKEN in the environment; the recipe
# is silent (@) so the token never reaches the log.
VERCEL ?= vercel
deploy: ## Build with current public/data and deploy to Vercel production
	@test -f $(WEB_DATA)/manifest.json || { echo "No data: run 'make web-data' first"; exit 1; }
	@echo "vercel pull -> build --prod -> deploy --prebuilt --prod (apps/web)"
	@cd apps/web && tok="$${VERCEL_TOKEN:+--token=$$VERCEL_TOKEN}" \
	  && $(VERCEL) pull --yes --environment=production $$tok \
	  && $(VERCEL) build --prod $$tok \
	  && $(VERCEL) deploy --prebuilt --prod $$tok

web-test-live: ## Browser smoke test against the production URL (LIVE_URL=...)
	cd apps/web && BASE_URL=$(LIVE_URL) pnpm exec playwright test

LIVE_URL ?= https://tracevault-swart.vercel.app
