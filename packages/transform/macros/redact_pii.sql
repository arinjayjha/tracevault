{#- Best-effort PII masking in Silver, with DuckDB regexp_replace (RE2: no lookarounds).
    The same patterns, in the same order, as the SDK's client-side redactor
    (packages/sdk/tracevault_sdk/redaction.py): API keys and card numbers first, because they
    contain digit runs the phone pattern would also match. The card pattern over-matches on
    purpose (13-19 digits, no Luhn check). Applied to payloads and error messages. -#}
{% macro redact_pii(column) -%}
regexp_replace(
    regexp_replace(
        regexp_replace(
            regexp_replace(
                {{ column }},
                '\b(?:sk|pk|rk)-[A-Za-z0-9_-]{16,}|\bAKIA[0-9A-Z]{16}\b|\bgh[pousr]_[A-Za-z0-9]{30,}\b',
                '[REDACTED_KEY]',
                'g'
            ),
            '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}',
            '[REDACTED_EMAIL]',
            'g'
        ),
        '\b(?:\d[ -]?){12,18}\d\b',
        '[REDACTED_CARD]',
        'g'
    ),
    '(?:\+\d{1,3}[ .-]?)?(?:\(\d{3}\)|\b\d{3})[ .-]?\d{3}[ .-]?\d{4}\b',
    '[REDACTED_PHONE]',
    'g'
)
{%- endmacro %}
