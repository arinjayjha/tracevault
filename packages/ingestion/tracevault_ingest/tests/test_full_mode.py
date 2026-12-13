"""Stage 3 verification against the Full-mode Docker stack (`make up`, then `make test-full`).

simulator --HTTP--> gateway container --landing on SeaweedFS--> committer container
--> Bronze in Lakekeeper/SeaweedFS. The counts must reconcile with the simulator's labels.

The stack is long-lived and shared across runs, so everything is scoped to this run: a unique
seed (fresh event_ids) and rows/DLQ records received after the test started.
"""

from __future__ import annotations

import random
import time
import urllib.request
import uuid
from datetime import UTC, datetime, timedelta

import pyarrow.compute as pc
import pytest
from pyiceberg.expressions import GreaterThanOrEqual, Reference
from pyiceberg.expressions.literals import literal

from tracevault_lakehouse.bronze import IDENTIFIER
from tracevault_lakehouse.catalog import get_catalog
from tracevault_lakehouse.settings import Settings, load_settings
from tracevault_lakehouse.storage import filesystem, list_complete_files, read_jsonl_gz
from tracevault_sdk.transport import HttpTransport, RetryPolicy, TransportError
from tracevault_sim.generate import generate_day

pytestmark = pytest.mark.full

GATEWAY = "http://localhost:8000"
COMMITTER_METRICS = "http://localhost:9101/metrics"
API_KEY = "dev-key"  # infra/.env: TRACEVAULT_API_KEYS=dev:dev-key


@pytest.fixture
def full_env(monkeypatch) -> Settings:
    monkeypatch.setenv("TRACEVAULT_MODE", "full")
    return load_settings()


def _get(url: str) -> tuple[int, str]:
    with urllib.request.urlopen(url, timeout=10) as resp:
        return resp.status, resp.read().decode()


def _metric(name: str) -> float:
    _, text = _get(COMMITTER_METRICS)
    for line in text.splitlines():
        if line.startswith(name + " ") or line.startswith(name + "{"):
            return float(line.rsplit(" ", 1)[1])
    return 0.0


def _post_all(bodies: list[bytes]) -> int:
    """POST every body, retrying like the SDK; return the summed accepted counts."""
    policy, rng, accepted = RetryPolicy(), random.Random(0), 0
    transport = HttpTransport(GATEWAY, API_KEY)
    try:
        for body in bodies:
            attempt = 0
            while True:
                attempt += 1
                try:
                    accepted += int(transport.post_body(body).get("accepted", 0))
                    break
                except TransportError as exc:
                    if not exc.retryable or attempt > policy.max_retries:
                        raise
                    time.sleep(policy.delay(attempt, exc.retry_after, rng))
    finally:
        transport.close()
    return accepted


def _bronze_rows_since(settings: Settings, start: datetime):
    table = get_catalog(settings).load_table(IDENTIFIER)
    flt = GreaterThanOrEqual(term=Reference("ingested_at"), value=literal(start.isoformat()))
    return table.scan(row_filter=flt, selected_fields=("event_id", "landing_file")).to_arrow()


def _dlq_records_since(settings: Settings, start: datetime) -> int:
    fs, root = filesystem(settings.dlq_root)
    days = {f"dt={(start + timedelta(days=i)).date().isoformat()}/" for i in range(2)}
    n = 0
    for path in list_complete_files(fs, root):
        if not any(path[len(root) + 1 :].startswith(d) for d in days):
            continue
        for record in read_jsonl_gz(fs, path):
            if datetime.fromisoformat(record["received_at"]) >= start:
                n += 1
    return n


def test_stack_is_healthy():
    status, body = _get(f"{GATEWAY}/health")
    assert status == 200, body
    status, _ = _get(COMMITTER_METRICS)
    assert status == 200


def test_simulated_day_reconciles_end_to_end(full_env):
    start = datetime.now(UTC) - timedelta(seconds=1)  # gateway clock vs ours: same host
    committed_before = _metric("events_committed_total")
    day = generate_day(
        (start - timedelta(days=1)).date(), traces_per_day=150, seed=f"full-{uuid.uuid4()}"
    )
    labels = day.labels

    accepted = _post_all(day.bodies)
    assert accepted == labels["expected_accepted"]

    # The committer container runs every TRACEVAULT_COMMIT_INTERVAL_S (10 s in infra/.env).
    deadline = time.monotonic() + 180
    rows = _bronze_rows_since(full_env, start)
    while rows.num_rows < accepted and time.monotonic() < deadline:
        time.sleep(3)
        rows = _bronze_rows_since(full_env, start)

    assert rows.num_rows == labels["expected_accepted"]  # exactly once: no loss, no extra copies
    assert len(pc.unique(rows["event_id"])) == labels["valid_unique_events"]
    assert _dlq_records_since(full_env, start) == labels["expected_dlq_records"]
    assert _metric("events_committed_total") - committed_before >= accepted

    # Every landing file of this run left pending/ (committed, then moved to processed/).
    fs, root = filesystem(full_env.landing_root)
    pending = f"{root}/pending"
    still_pending = {p[len(pending) + 1 :] for p in list_complete_files(fs, pending)}
    assert not set(pc.unique(rows["landing_file"]).to_pylist()) & still_pending
