"""Anomaly detector quality on a seeded 14-day fixture (plan Stage 4):
catches >= 80% of the injected incidents, with <= 2 false positives per agent-week.

An incident counts as caught when any anomaly of the same agent is detected inside its window.
An anomaly is a false positive when it is not inside, or within 2 hours after, an incident of
the same agent (an hourly window that straddles the end of an incident is not a false alarm).
"""

from __future__ import annotations

from collections import Counter
from datetime import date, datetime, timedelta

import duckdb

START = date(2026, 11, 30)  # a Monday: the fixture is exactly two ISO weeks
DAYS = 14
GRACE = timedelta(hours=2)


def test_detector_catches_incidents_with_few_false_positives(pipeline):
    pipeline.simulate(START, days=DAYS)
    pipeline.commit()
    pipeline.load()
    pipeline.dbt("build")

    incidents = [
        (
            i["agent"],
            datetime.fromisoformat(i["start"]),
            datetime.fromisoformat(i["end"]),
            i["kind"],
        )
        for day in pipeline.labels()
        for i in day["incidents"]
    ]
    with duckdb.connect(str(pipeline.db), read_only=True, config={"TimeZone": "UTC"}) as con:
        anomalies = con.execute(
            "SELECT agent_name, detected_at, anomaly_type, description FROM gold.gold_anomalies"
        ).fetchall()
        agents = con.execute("SELECT DISTINCT agent_name FROM gold.gold_traces_summary").fetchall()

    assert len(incidents) >= 4, incidents
    caught = [i for i in incidents if any(a[0] == i[0] and i[1] <= a[1] < i[2] for a in anomalies)]
    false_positives = [
        a
        for a in anomalies
        if not any(a[0] == i[0] and i[1] <= a[1] < i[2] + GRACE for i in incidents)
    ]
    per_agent_week = Counter((a[0], a[1].isocalendar()[:2]) for a in false_positives)
    report = (
        f"caught {len(caught)}/{len(incidents)}; missed {sorted(set(incidents) - set(caught))}; "
        f"false positives {false_positives}"
    )

    print(report)  # visible with -s: the numbers quoted in docs/versions.md
    assert len(caught) >= 0.8 * len(incidents), report
    assert len(agents) == 4
    assert max(per_agent_week.values(), default=0) <= 2, report
