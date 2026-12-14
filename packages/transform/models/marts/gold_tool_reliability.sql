-- Gold 4: tool x day (UTC, by span start). A logical call is its attempt-1 span; retries are
-- extra calls, so avg_attempts = calls / logical calls.
select
    start_time::date as day,
    tool_name,
    count(*) as n_calls,
    count(*) filter (where attempt = 1) as n_logical_calls,
    count(*) filter (where status = 'ERROR') as n_errors,
    count(*) filter (where status = 'TIMEOUT') as n_timeouts,
    quantile_cont(duration_ms, 0.95)::double as p95_duration_ms,
    (count(*) / nullif(count(*) filter (where attempt = 1), 0))::double as avg_attempts
from {{ ref('stg_spans') }}
where span_type = 'TOOL_CALL'
group by all
