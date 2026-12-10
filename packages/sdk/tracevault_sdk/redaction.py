"""Optional client-side redaction: `configure(redact=redact_pii)` masks common PII in payloads
before they leave the process. Best effort, like Silver's server-side redaction: regexes can't
catch everything, which is why retention limits and Silver-only exports also exist."""

from __future__ import annotations

import re

# Order matters: API keys and card numbers contain digit runs a phone pattern would also match.
_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    (
        re.compile(
            r"\b(?:sk|pk|rk)-[A-Za-z0-9_-]{16,}"
            r"|\bAKIA[0-9A-Z]{16}\b"
            r"|\bgh[pousr]_[A-Za-z0-9]{30,}\b"
        ),
        "[REDACTED_KEY]",
    ),
    (re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"), "[REDACTED_EMAIL]"),
    # 13-19 digits with optional single spaces/dashes. Over-matches on purpose (no Luhn check).
    (re.compile(r"\b(?:\d[ -]?){12,18}\d\b"), "[REDACTED_CARD]"),
    (
        re.compile(r"(?:\+\d{1,3}[ .-]?)?(?:\(\d{3}\)|\b\d{3})[ .-]?\d{3}[ .-]?\d{4}\b"),
        "[REDACTED_PHONE]",
    ),
]


def redact_pii(text: str) -> str:
    for pattern, replacement in _PATTERNS:
        text = pattern.sub(replacement, text)
    return text
