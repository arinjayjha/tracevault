-- Gold 2: one row per trace (complete or not). The UI filters on is_complete for trace-level
-- KPIs, and shows "span details not retained" when has_span_details is false.
select
    traces.trace_id,
    traces.agent_name,
    traces.session_id,
    traces.start_time,
    traces.end_time,
    traces.duration_ms,
    traces.final_status,
    traces.is_complete,
    traces.is_runaway_loop,
    traces.loop_tool,
    traces.max_tool_repeats,
    traces.n_spans,
    traces.n_llm_calls,
    traces.n_tool_calls,
    traces.n_retries,
    traces.n_failed_spans,
    traces.unpriced_spans,
    traces.total_cost_usd,
    traces.input_tokens,
    traces.output_tokens,
    traces.cached_input_tokens,
    traces.reasoning_tokens,
    traces.models_used,
    detail.trace_id is not null as has_span_details
from {{ ref('int_traces') }} as traces
left join {{ ref('int_trace_detail_set') }} as detail on traces.trace_id = detail.trace_id
