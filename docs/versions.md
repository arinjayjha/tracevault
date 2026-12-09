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

## Spike status
- Lite mode (SqlCatalog + local FS): **8/8 checks pass**.
- Full mode (Lakekeeper + SeaweedFS): **8/8 checks pass** (after adding the `seaweedfs` host entry, finding 2).
