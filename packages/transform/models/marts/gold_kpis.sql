-- Headline KPIs (one row). Trace-level KPIs use complete traces only, and a trace's outcome is
-- its root span's final status: a call that failed and then succeeded on retry is not an error.
-- Percentiles come from trace rows, never from averaging other percentiles.
with trace_stats as (
    select
        count(*)::bigint as total_traces,
        count(*) filter (where is_complete)::bigint as complete_traces,
        avg((final_status <> 'OK')::int) filter (where is_complete)::double as trace_error_rate,
        quantile_cont(duration_ms, 0.95) filter (where is_complete)::double
            as p95_trace_duration_ms
    from {{ ref('int_traces') }}
),

span_stats as (
    select
        count(*)::bigint as total_spans,
        (coalesce(sum(input_tokens), 0) + coalesce(sum(output_tokens), 0))::bigint as total_tokens,
        coalesce({{ sum_usd('estimated_cost_usd') }}, 0) as total_cost_usd,
        max(end_time) as data_through
    from {{ ref('stg_spans') }}
)

select
    trace_stats.total_traces,
    trace_stats.complete_traces,
    span_stats.total_spans,
    span_stats.total_tokens,
    span_stats.total_cost_usd,
    trace_stats.trace_error_rate,
    trace_stats.p95_trace_duration_ms,
    span_stats.data_through
from trace_stats
cross join span_stats
