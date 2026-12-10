"""`tracevault-sim`: dry-run determinism across processes, direct mode, HTTP mode."""

from __future__ import annotations

import json
import os
import subprocess
import sys

from tracevault_lakehouse.storage import filesystem, list_complete_files, read_jsonl_gz
from tracevault_sim.cli import main


def run_dry(hash_seed: str) -> str:
    env = {**os.environ, "PYTHONHASHSEED": hash_seed}
    out = subprocess.run(
        [
            sys.executable,
            "-m",
            "tracevault_sim.cli",
            "--start",
            "2026-01-15",
            "--end",
            "2026-01-15",
            "--traces-per-day",
            "200",
            "--dry-run",
        ],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return out


def test_dry_run_hash_is_identical_across_processes_and_hash_seeds():
    """Stage 2 verification: same date -> byte-identical events, independent of hash()."""
    first, second = run_dry("1"), run_dry("2")
    assert "sha256=" in first
    assert first == second


def _landed(settings) -> list[dict]:
    fs, landing = filesystem(settings.landing_root)
    return [r for p in list_complete_files(fs, f"{landing}/pending") for r in read_jsonl_gz(fs, p)]


def _labels(settings, day: str) -> dict:
    path = settings.data_dir / "sim" / "labels" / f"dt={day}.json"
    return json.loads(path.read_text())


def test_direct_mode_lands_events_and_writes_ground_truth(lite_env, capsys):
    code = main(["--start", "2026-01-15", "--days", "2", "--traces-per-day", "150"])

    assert code == 0
    first, second = _labels(lite_env, "2026-01-15"), _labels(lite_env, "2026-01-16")
    assert len(_landed(lite_env)) == first["expected_accepted"] + second["expected_accepted"]
    assert "2026-01-16" in capsys.readouterr().out


def test_landing_partitions_follow_the_simulated_delivery_date(lite_env):
    main(["--start", "2026-01-15", "--traces-per-day", "50"])
    fs, landing = filesystem(lite_env.landing_root)
    days = {p.split("/dt=")[1].split("/")[0] for p in list_complete_files(fs, landing)}
    assert days <= {"2026-01-15", "2026-01-16"}  # traces near midnight land the next day


def test_http_mode_goes_through_the_real_gateway(live_gateway):
    code = main(
        [
            "--start",
            "2026-01-15",
            "--traces-per-day",
            "100",
            "--mode",
            "http",
            "--endpoint",
            live_gateway.url,
            "--api-key",
            live_gateway.api_key,
        ]
    )
    assert code == 0
    labels = _labels(live_gateway.settings, "2026-01-15")
    assert len(_landed(live_gateway.settings)) == labels["expected_accepted"]


def test_http_mode_fails_cleanly_on_a_bad_api_key(live_gateway, capsys):
    code = main(
        [
            "--start",
            "2026-01-15",
            "--traces-per-day",
            "20",
            "--mode",
            "http",
            "--endpoint",
            live_gateway.url,
            "--api-key",
            "wrong",
        ]
    )
    assert code == 1
    assert "401" in capsys.readouterr().err
