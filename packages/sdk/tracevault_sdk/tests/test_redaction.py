from __future__ import annotations

import pytest

from tracevault_sdk.redaction import redact_pii


@pytest.mark.parametrize(
    ("text", "leaked"),
    [
        ("mail me at ana.lopez+orders@example.co.uk please", "ana.lopez+orders@example.co.uk"),
        ("card 4111 1111 1111 1111 exp 12/29", "4111 1111 1111 1111"),
        ("card 4111-1111-1111-1111", "4111-1111-1111-1111"),
        ("call +1 (415) 555-0137 now", "555-0137"),
        ("key sk-live-9fA3kQ7xZ2mN8pR4tV6w", "sk-live-9fA3kQ7xZ2mN8pR4tV6w"),
    ],
)
def test_common_pii_is_masked(text, leaked):
    out = redact_pii(text)
    assert leaked not in out
    assert "[REDACTED" in out


def test_ordinary_text_is_unchanged():
    text = 'Order A-17 shipped on 2026-01-15, 3 items, total 42.50 USD {"ok": true}'
    assert redact_pii(text) == text
