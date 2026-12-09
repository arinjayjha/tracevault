# TraceVault

AI agent & LLM telemetry lakehouse: Python SDK → FastAPI gateway → durable landing → Apache Iceberg (Bronze) → DuckDB + dbt (Silver/Gold) → static Next.js + DuckDB-WASM UI.

The full design, stages, and decisions are in [docs/project-plan.md](docs/project-plan.md).

> Status: Stage 0 (environment, infra, integration spike).

## Prerequisites
- WSL2 (Ubuntu) or Linux/macOS; keep this repo outside OneDrive/Dropbox.
- Docker (Docker Desktop with WSL integration enabled for your distro).
- [`uv`](https://docs.astral.sh/uv/), `make`.

## Full Mode host setup (one time)
Lakekeeper gives every client the S3 endpoint `http://seaweedfs:8333`. Inside Docker that name
resolves automatically; on your machine it must point to localhost:

```bash
# WSL: stop WSL from regenerating /etc/hosts, then add the entry
printf '\n[network]\ngenerateHosts = false\n' | sudo tee -a /etc/wsl.conf
echo '127.0.0.1 seaweedfs' | sudo tee -a /etc/hosts
make check-hosts
```
(Linux/macOS: only the second line. CI does the same in its workflow.)

## Quick start
```bash
make up          # SeaweedFS + Postgres + Lakekeeper, initialized and healthy
make spike       # Stage 0 integration spike (Lite + Full mode)
make down        # stop (keeps data); `make nuke` also deletes volumes
```
