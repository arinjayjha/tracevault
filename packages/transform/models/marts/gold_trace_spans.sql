-- Gold 3: every span of the traces in int_trace_detail_set, for the waterfall view.
-- Payloads are cut to 2 KB here, after Silver has redacted them; payload_truncated is true when
-- either the SDK (8 KB) or this cut shortened a payload.
-- trace_offset_ms depends on other spans of the trace, so it lives here and not in Silver.
select
    spans.trace_id,
    spans.span_id,
    spans.parent_span_id,
    spans.event_id,
    spans.agent_name,
    spans.span_type,
    spans.span_name,
    spans.provider,
    spans.model_name,
    spans.tool_name,
    spans.status,
    spans.attempt,
    spans.is_retry,
    spans.error_type,
    spans.error_message,
    spans.input_tokens,
    spans.output_tokens,
    spans.cached_input_tokens,
    spans.reasoning_tokens,
    spans.start_time,
    spans.end_time,
    spans.duration_ms,
    date_diff(
        'millisecond', min(spans.start_time) over (partition by spans.trace_id), spans.start_time
    )
        as trace_offset_ms,
    left(spans.input_payload, 2048) as input_payload,
    left(spans.output_payload, 2048) as output_payload,
    coalesce(spans.payload_truncated, false)
    or coalesce(length(spans.input_payload) > 2048, false)
    or coalesce(length(spans.output_payload) > 2048, false) as payload_truncated,
    spans.attributes,
    spans.estimated_cost_usd,
    spans.cost_status
from {{ ref('stg_spans') }} as spans
semi join {{ ref('int_trace_detail_set') }} as detail on spans.trace_id = detail.trace_id
