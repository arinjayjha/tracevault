-- Silver: one row per event_id, typed, PII-masked, priced. Append-only incremental:
--   1. take mirror rows committed after the newest committed_at already in Silver
--      (late-arriving spans need no lookback: they get a new committed_at);
--   2. keep the first copy of each event_id within that batch;
--   3. anti-join against Silver, so the first copy ever committed wins.
-- Row-local derivations only (duration_ms, is_retry, cost): an append batch can't correct
-- earlier rows, so anything that depends on other spans of the trace is computed in Gold.
{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        on_schema_change='fail',
    )
}}

with batch as (
    select *
    from {{ source('raw', 'bronze_spans') }}
    {% if is_incremental() %}
        where committed_at > (select coalesce(max(committed_at), '-infinity'::timestamptz) from {{ this }})
    {% endif %}
    qualify row_number() over (partition by event_id order by committed_at, ingested_at) = 1
),

new_events as (
    select batch.*
    from batch
    {% if is_incremental() %}
        anti join {{ this }} as silver on batch.event_id = silver.event_id
    {% endif %}
),

priced as (
    select
        new_events.*,
        pricing.input_per_1m,
        pricing.output_per_1m,
        pricing.cached_input_per_1m
    from new_events
    left join {{ ref('model_pricing') }} as pricing
        on new_events.span_type = 'LLM_CALL'
            and new_events.provider = pricing.provider
            and new_events.model_name = pricing.model_name
            and new_events.start_time >= pricing.valid_from
            and (pricing.valid_to is null or new_events.start_time < pricing.valid_to)
)

select
    event_id,
    schema_version,
    trace_id,
    span_id,
    parent_span_id,
    session_id,
    agent_name,
    span_type,
    span_name,
    provider,
    model_name,
    tool_name,
    status,
    attempt,
    attempt > 1 as is_retry,
    error_type,
    {{ redact_pii('error_message') }} as error_message,
    input_tokens,
    output_tokens,
    cached_input_tokens,
    reasoning_tokens,
    start_time,
    end_time,
    date_diff('millisecond', start_time, end_time) as duration_ms,
    {{ redact_pii('input_payload') }} as input_payload,
    {{ redact_pii('output_payload') }} as output_payload,
    payload_truncated,
    attributes,
    environment,
    sdk_version,
    -- cost = (input - cached) * in + cached * cached_in + output * out, per 1M tokens.
    -- Never a silent $0: an LLM span without a matching price is NULL + UNPRICED.
    case
        when span_type <> 'LLM_CALL' then 0.0
        when input_per_1m is null then null
        else (
            (coalesce(input_tokens, 0) - coalesce(cached_input_tokens, 0)) * input_per_1m
            + coalesce(cached_input_tokens, 0) * cached_input_per_1m
            + coalesce(output_tokens, 0) * output_per_1m
        ) / 1e6
    end::double as estimated_cost_usd,
    case
        when span_type <> 'LLM_CALL' then 'NOT_APPLICABLE'
        when input_per_1m is null then 'UNPRICED'
        else 'PRICED'
    end as cost_status,
    ingested_at,
    committed_at
from priced
