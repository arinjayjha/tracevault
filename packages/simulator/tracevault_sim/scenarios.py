"""Scenario knobs: agent personas, the traffic curve, the incident schedule and chaos rates.

Everything random is drawn from `seeded_rng(seed, key)`, which hashes its inputs with SHA-256.
Python's built-in `hash()` is salted per process (PYTHONHASHSEED), so it is never used: the same
(seed, date) must give byte-identical output in every process, on every machine.
"""

from __future__ import annotations

import hashlib
import math
import random
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

DEFAULT_SEED = "tracevault"
TRACES_PER_DAY = 2000

# Chaos rates (fractions of generated spans unless noted).
DUPLICATE_RATE = 0.03  # re-sent later with the same event_id (SDK retry after a lost response)
INVALID_RATE = 0.01  # replaced by a contract-violating copy -> DLQ
PII_RATE = 0.03  # of LLM prompts: a fake email / phone / card / API key
TRUNCATION_RATE = 0.004  # of LLM prompts: a long context, cut at 8 KB by the SDK
GARBAGE_BODIES_PER_DAY = (0, 1, 1, 2)  # whole request bodies that aren't a valid batch
BATCH_SIZE = 200  # events per request body

INCIDENTS_PER_WEEK = 2
INCIDENT_KINDS = ("latency", "errors", "runaway")


@dataclass(frozen=True)
class Persona:
    name: str
    share: float  # fraction of all traces
    root_span: str
    loop_tool: str  # the tool a runaway loop calls over and over


AGENTS: tuple[Persona, ...] = (
    Persona("support-triage-agent", 0.35, "handle_ticket", "lookup_order"),
    Persona("research-assistant", 0.20, "research_question", "web_search"),
    Persona("code-review-agent", 0.20, "review_pull_request", "fetch_diff"),
    Persona("sql-analyst-agent", 0.25, "answer_data_question", "run_query"),
)
AGENT_NAMES = tuple(a.name for a in AGENTS)
# Agents on a newer SDK that reports the token breakdown (contract schema_version 2):
# their LLM spans carry cached_input_tokens / reasoning_tokens. Fixed, so v1 and v2 always
# coexist in every simulated day.
V2_AGENTS = frozenset({"research-assistant", "code-review-agent"})
CACHE_HIT_RATE = 0.6  # of v2 LLM calls that reuse a cached prompt prefix


def seeded_rng(seed: str, key: str) -> random.Random:
    digest = hashlib.sha256(f"{seed}:{key}".encode()).digest()
    return random.Random(int.from_bytes(digest[:16], "big"))


# ------------------------------------------------------------------ traffic curve

# Diurnal curve (UTC): peak around 14:00, nights at about a quarter of the peak.
HOUR_WEIGHTS: tuple[float, ...] = tuple(
    0.25 + 0.75 * math.exp(-(((h - 14) / 4.5) ** 2)) for h in range(24)
)


def day_factor(d: date) -> float:
    """Weekdays run above the average, weekends below; the weekly mean is 1.0."""
    return 0.75 if d.weekday() >= 5 else 1.1


def expected_traces(d: date, hour: int, persona: Persona, traces_per_day: int) -> float:
    return traces_per_day * persona.share * day_factor(d) * HOUR_WEIGHTS[hour] / sum(HOUR_WEIGHTS)


# ------------------------------------------------------------------ incidents


@dataclass(frozen=True)
class Incident:
    agent: str
    kind: str  # latency | errors | runaway
    start: datetime
    end: datetime
    latency_factor: float  # used by "latency" incidents

    def active(self, agent: str, at: datetime) -> bool:
        return agent == self.agent and self.start <= at < self.end

    def label(self) -> dict[str, str]:
        return {
            "agent": self.agent,
            "kind": self.kind,
            "start": self.start.isoformat(),
            "end": self.end.isoformat(),
        }


def incidents_for_week(year: int, week: int, seed: str = DEFAULT_SEED) -> list[Incident]:
    """Exactly INCIDENTS_PER_WEEK incidents per ISO week, on different days, in daytime hours
    (so the affected agent-hours have enough traffic for the anomaly detector to score)."""
    rng = seeded_rng(seed, f"incidents:{year}-W{week:02d}")
    days = sorted(rng.sample(range(1, 8), INCIDENTS_PER_WEEK))
    out = []
    for iso_day in days:
        d = date.fromisocalendar(year, week, iso_day)
        start = datetime(d.year, d.month, d.day, rng.randint(9, 19), tzinfo=UTC)
        out.append(
            Incident(
                agent=rng.choice(AGENT_NAMES),
                kind=rng.choice(INCIDENT_KINDS),
                start=start,
                end=start + timedelta(hours=rng.randint(1, 3)),
                latency_factor=rng.uniform(3.0, 5.0),
            )
        )
    return out


def incidents_for_day(d: date, seed: str = DEFAULT_SEED) -> list[Incident]:
    year, week, _ = d.isocalendar()
    return [i for i in incidents_for_week(year, week, seed) if i.start.date() == d]
