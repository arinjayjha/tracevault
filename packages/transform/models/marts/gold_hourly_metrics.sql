-- Gold 1: hour x agent x model (model_name is null for non-LLM spans), by span start hour.
-- Counts and sums re-aggregate correctly in the UI; the percentiles are for display at this
-- exact grain only (never average or sum them across rows).
select
    date_trunc('hour', start_time) as hour,
    agent_name,
    model_name,
    count(*) as n_spans,
    count(*) filter (where span_type = 'LLM_CALL') as n_llm_calls,
    count(*) filter (where span_type = 'TOOL_CALL') as n_tool_calls,
    count(*) filter (where status <> 'OK') as n_errors,
    count(*) filter (where status = 'TIMEOUT') as n_timeouts,
    count(*) filter (where is_retry) as n_retries,
    coalesce(sum(input_tokens), 0)::bigint as input_tokens,
    coalesce(sum(output_tokens), 0)::bigint as output_tokens,
    coalesce(sum(cached_input_tokens), 0)::bigint as cached_input_tokens,
    coalesce(sum(reasoning_tokens), 0)::bigint as reasoning_tokens,
    coalesce({{ sum_usd('estimated_cost_usd') }}, 0) as cost_usd,
    count(*) filter (where cost_status = 'UNPRICED') as unpriced_spans,
    quantile_cont(duration_ms, 0.50)::double as p50_duration_ms,
    quantile_cont(duration_ms, 0.95)::double as p95_duration_ms,
    quantile_cont(duration_ms, 0.99)::double as p99_duration_ms
from {{ ref('stg_spans') }}
group by all
