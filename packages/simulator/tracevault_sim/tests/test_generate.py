"""Simulator: deterministic, valid span trees, realistic volume, labelled chaos (ground truth)."""

from __future__ import annotations

import json
import statistics
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from functools import cache
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from tracevault_contracts import MAX_PAYLOAD_CHARS, parse_span_event
from tracevault_ingest.processing import process_batch
from tracevault_lakehouse.storage import filesystem, list_complete_files, read_jsonl_gz
from tracevault_sdk.redaction import redact_pii
from tracevault_sim.generate import DayResult, generate_day
from tracevault_sim.scenarios import AGENTS, V2_AGENTS, incidents_for_day

WEEKDAY = date(2026, 1, 14)  # Wednesday
WEEKEND = date(2026, 1, 17)  # Saturday


@cache
def full_day(d: date) -> DayResult:
    return generate_day(d)


def ts(value: str) -> datetime:
    return datetime.fromisoformat(value)


def valid_events(day: DayResult) -> list[dict[str, Any]]:
    """Unique events that pass the contract, as the gateway would accept them."""
    seen: dict[str, dict[str, Any]] = {}
    for body in day.bodies:
        try:
            events = json.loads(body)["events"]
        except (ValueError, KeyError, TypeError):
            continue
        for e in events:
            try:
                parse_span_event(e)
            except ValueError:
                continue
            seen.setdefault(e["event_id"], e)
    return list(seen.values())


def find_day_with_incident(kind: str) -> tuple[date, Any]:
    d = date(2026, 1, 1)
    for _ in range(120):
        for inc in incidents_for_day(d):
            if inc.kind == kind:
                return d, inc
        d += timedelta(days=1)
    raise AssertionError(f"no {kind} incident in 120 days")


# ------------------------------------------------------------------ determinism


def test_same_date_is_byte_identical():
    a = generate_day(WEEKDAY, traces_per_day=300)
    b = generate_day(WEEKDAY, traces_per_day=300)
    assert a.bodies == b.bodies
    assert a.labels == b.labels
    assert a.digest == b.digest


def test_different_dates_and_seeds_differ():
    base = generate_day(WEEKDAY, traces_per_day=100)
    assert generate_day(WEEKDAY + timedelta(days=1), traces_per_day=100).digest != base.digest
    assert generate_day(WEEKDAY, traces_per_day=100, seed="other").digest != base.digest


# ------------------------------------------------------------------ structure (property)


@settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(d=st.dates(min_value=date(2020, 1, 1), max_value=date(2030, 12, 31)))
def test_property_generated_traces_are_valid_dags_with_consistent_timestamps(d):
    day = generate_day(d, traces_per_day=40)
    by_trace: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for s in day.spans:
        parse_span_event(s)
        by_trace[s["trace_id"]].append(s)

    assert len({s["event_id"] for s in day.spans}) == len(day.spans)
    for trace_id, spans in by_trace.items():
        ids = {s["span_id"]: s for s in spans}
        assert len(ids) == len(spans), f"duplicate span_id in {trace_id}"
        roots = [s for s in spans if s["parent_span_id"] is None]
        assert len(roots) == 1
        assert ts(roots[0]["start_time"]).date() == d
        for s in spans:
            # walk to the root: every parent exists in the same trace, no cycles
            seen, cur = set(), s
            while cur["parent_span_id"] is not None:
                assert cur["span_id"] not in seen
                seen.add(cur["span_id"])
                parent = ids[cur["parent_span_id"]]
                assert ts(parent["start_time"]) <= ts(cur["start_time"])
                assert ts(cur["end_time"]) <= ts(parent["end_time"])
                cur = parent
            assert cur is roots[0]


def test_spans_are_emitted_children_first_in_end_time_order():
    day = generate_day(WEEKDAY, traces_per_day=100)
    ends = [ts(s["end_time"]) for s in day.spans]
    assert ends == sorted(ends)


# ------------------------------------------------------------------ volume & shape


def test_daily_volume_and_spans_per_trace():
    day = full_day(WEEKDAY)
    traces = day.labels["traces"]
    assert 1900 <= traces <= 2600  # ~2,000/day average; weekdays run above it
    assert 5.0 <= day.labels["spans"] / traces <= 9.0
    assert {s["agent_name"] for s in day.spans} == {a.name for a in AGENTS}


def test_weekends_are_quieter_and_nights_are_about_a_quarter_of_peak():
    assert full_day(WEEKEND).labels["traces"] < 0.8 * full_day(WEEKDAY).labels["traces"]
    roots = [s for s in full_day(WEEKDAY).spans if s["parent_span_id"] is None]
    per_hour = Counter(ts(r["start_time"]).hour for r in roots)
    night = statistics.mean(per_hour[h] for h in (2, 3, 4))
    peak = statistics.mean(per_hour[h] for h in (13, 14, 15))
    assert 0.15 <= night / peak <= 0.4


def test_most_agent_hours_have_enough_traces_for_anomaly_scoring():
    roots = [s for s in full_day(WEEKDAY).spans if s["parent_span_id"] is None]
    per = Counter((r["agent_name"], ts(r["start_time"]).hour) for r in roots)
    cells = [per[(a.name, h)] for a in AGENTS for h in range(24)]
    assert sum(c >= 10 for c in cells) / len(cells) >= 0.6


def test_two_agents_send_v2_llm_spans_and_the_rest_stay_v1():
    spans = full_day(WEEKDAY).spans
    by_version = Counter(
        (s["agent_name"], s["span_type"] == "LLM_CALL", s["schema_version"]) for s in spans
    )
    for agent in AGENTS:
        v2 = agent.name in V2_AGENTS
        assert by_version[(agent.name, True, 2 if v2 else 1)] > 0
        assert by_version[(agent.name, True, 1 if v2 else 2)] == 0
        assert by_version[(agent.name, False, 2)] == 0  # no breakdown, no v2 (like the SDK)
    assert len(V2_AGENTS) == 2


def test_v2_breakdowns_are_subsets_and_realistic():
    v2 = [s for s in full_day(WEEKDAY).spans if s["schema_version"] == 2]
    assert all(s["cached_input_tokens"] <= s["input_tokens"] for s in v2)
    assert all(s["reasoning_tokens"] <= s["output_tokens"] for s in v2)
    hit_rate = sum(s["cached_input_tokens"] > 0 for s in v2) / len(v2)
    assert 0.45 < hit_rate < 0.75  # ~60% of calls reuse a cached prompt prefix
    assert sum(s["reasoning_tokens"] > 0 for s in v2 if s["status"] == "OK") > 0
    assert all(s["reasoning_tokens"] == 0 for s in v2 if s["output_tokens"] == 0)


# ------------------------------------------------------------------ chaos + ground truth


def test_ground_truth_reconciles_with_the_real_gateway_validation(lite_env):
    day = generate_day(WEEKDAY, traces_per_day=400)
    accepted = 0
    for body, delivered_at in day.deliveries:
        accepted += process_batch(body, lite_env, now=delivered_at).accepted

    fs, landing = filesystem(lite_env.landing_root)
    landed = [r for p in list_complete_files(fs, landing) for r in read_jsonl_gz(fs, p)]
    fs, dlq_root = filesystem(lite_env.dlq_root)
    dlq = [r for p in list_complete_files(fs, dlq_root) for r in read_jsonl_gz(fs, p)]

    labels = day.labels
    assert accepted == len(landed) == labels["expected_accepted"]
    assert len({r["event_id"] for r in landed}) == labels["valid_unique_events"]
    assert len(dlq) == labels["expected_dlq_records"]
    assert labels["expected_accepted"] == labels["valid_unique_events"] + labels["duplicate_sends"]
    assert labels["expected_dlq_records"] == labels["invalid_events"] + labels["garbage_bodies"]


def test_chaos_rates_match_the_plan():
    labels = full_day(WEEKDAY).labels
    spans = labels["spans"]
    assert 0.02 <= labels["duplicate_sends"] / spans <= 0.04
    assert 0.005 <= labels["invalid_events"] / spans <= 0.015
    assert set(labels["invalid_kinds"]) == {
        "wrong_type",
        "missing_field",
        "unknown_field",
        "bad_id",
        "bad_time",
    }


def test_duplicates_are_exact_resends_of_the_same_event():
    day = generate_day(WEEKDAY, traces_per_day=400)
    sent: dict[str, list[str]] = defaultdict(list)
    for body in day.bodies:
        try:
            events = json.loads(body)["events"]
        except (ValueError, KeyError, TypeError):
            continue
        for e in events:
            if isinstance(e, dict) and "event_id" in e:
                sent[e["event_id"]].append(json.dumps(e, sort_keys=True))
    dups = {k: v for k, v in sent.items() if len(v) > 1}
    assert sum(len(v) - 1 for v in dups.values()) == day.labels["duplicate_sends"]
    assert all(len(set(v)) == 1 for v in dups.values())


def test_pii_labels_are_exact():
    day = full_day(WEEKDAY)
    labelled = set(day.labels["pii_event_ids"])
    assert labelled
    for e in valid_events(day):
        payloads = [p for p in (e["input_payload"], e["output_payload"]) if p]
        has_pii = any(redact_pii(p) != p for p in payloads)
        assert has_pii == (e["event_id"] in labelled), e["event_id"]


def test_large_payloads_are_truncated_and_flagged():
    events = valid_events(full_day(WEEKDAY))
    truncated = [e for e in events if e["payload_truncated"]]
    assert len(truncated) == full_day(WEEKDAY).labels["truncated_payloads"] > 0
    assert all(len(e["input_payload"]) == MAX_PAYLOAD_CHARS for e in truncated)


def test_retries_are_sibling_spans_with_increasing_attempts():
    events = valid_events(full_day(WEEKDAY))
    retries = [e for e in events if e["attempt"] > 1]
    assert retries
    index = {(e["trace_id"], e["parent_span_id"], e["span_name"], e["attempt"]) for e in events}
    complete = [
        r
        for r in retries
        if all(
            (r["trace_id"], r["parent_span_id"], r["span_name"], a) in index
            for a in range(1, r["attempt"])
        )
    ]
    assert len(complete) >= 0.9 * len(retries)  # the rest lost an earlier attempt to chaos


# ------------------------------------------------------------------ incidents


def test_about_two_incidents_per_week():
    d, total = date(2026, 1, 5), 0  # Monday
    for _ in range(8 * 7):
        total += len(incidents_for_day(d))
        d += timedelta(days=1)
    assert total == 16


def test_runaway_loop_labels_are_exact():
    d, inc = find_day_with_incident("runaway")
    day = full_day(d)
    labelled = set(day.labels["runaway_trace_ids"])
    assert labelled
    calls: Counter[tuple[str, str | None, str]] = Counter(
        (s["trace_id"], s["parent_span_id"], s["tool_name"])
        for s in day.spans
        if s["span_type"] == "TOOL_CALL"
    )
    looping = {trace for (trace, _, _), n in calls.items() if n >= 5}
    assert looping == labelled
    assert {s["agent_name"] for s in day.spans if s["trace_id"] in labelled} == {inc.agent}


def _window_stats(day: DayResult, inc: Any) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    leaves = [
        s
        for s in day.spans
        if s["agent_name"] == inc.agent and s["span_type"] in ("LLM_CALL", "TOOL_CALL")
    ]
    inside = [s for s in leaves if inc.start <= ts(s["start_time"]) < inc.end]
    outside = [s for s in leaves if not inc.start <= ts(s["start_time"]) < inc.end]
    return inside, outside


def test_error_incidents_spike_errors_and_timeouts():
    d, inc = find_day_with_incident("errors")
    inside, outside = _window_stats(full_day(d), inc)

    def rate(spans: list[dict[str, Any]]) -> float:
        return sum(s["status"] != "OK" for s in spans) / len(spans)

    assert rate(inside) >= 0.2
    assert rate(inside) >= 5 * rate(outside)
    assert any(s["status"] == "TIMEOUT" for s in inside)


def test_latency_incidents_slow_the_agent_down_three_to_five_times():
    d, inc = find_day_with_incident("latency")
    inside, outside = _window_stats(full_day(d), inc)

    def median_ms(spans: list[dict[str, Any]]) -> float:
        ok = [s for s in spans if s["status"] == "OK"]
        return statistics.median(
            (ts(s["end_time"]) - ts(s["start_time"])).total_seconds() * 1000 for s in ok
        )

    assert 2.5 <= median_ms(inside) / median_ms(outside) <= 6


def test_incidents_are_listed_in_the_labels():
    d, inc = find_day_with_incident("errors")
    labels = full_day(d).labels
    assert {"agent": inc.agent, "kind": "errors"}.items() <= next(
        i for i in labels["incidents"] if i["kind"] == "errors"
    ).items()


@pytest.mark.parametrize("kind", ["latency", "errors", "runaway"])
def test_every_incident_kind_occurs(kind):
    find_day_with_incident(kind)
