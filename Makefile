SHELL := /bin/bash
COMPOSE := docker compose --env-file infra/.env -f infra/docker-compose.yml
UV := uv

.PHONY: help up down nuke ps logs check-hosts spike-lite spike-full spike lint fmt test

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

infra/.env:
	cp infra/.env.example infra/.env

up: infra/.env ## Start Full Mode infra and wait until healthy + initialized
	$(COMPOSE) up -d
	@# `up --wait` treats finished one-shot init jobs as failures, so wait on the last one explicitly
	@# (storage-init must already have succeeded, because lakekeeper-init depends on it).
	@code=$$(docker wait $$($(COMPOSE) ps -a -q lakekeeper-init)); \
	if [ "$$code" != "0" ]; then $(COMPOSE) logs lakekeeper-init; echo "lakekeeper-init failed (exit $$code)"; exit 1; fi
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

lint: ## Ruff lint + format check
	$(UV) run ruff check .
	$(UV) run ruff format --check .

fmt: ## Auto-format
	$(UV) run ruff format .
	$(UV) run ruff check --fix .

test: ## Run tests
	$(UV) run pytest
