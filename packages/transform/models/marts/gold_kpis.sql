-- Gold (walking skeleton): one row of headline KPIs. Percentiles are computed from
-- trace-level rows, never by averaging other percentiles.
with traces as (
    select
        trace_id,
        date_diff('millisecond', min(start_time), max(end_time)) as trace_duration_ms,
        bool_or(status <> 'OK') as has_error
    from {{ ref('stg_spans') }}
    group by trace_id
)

select
    (select count(*) from traces)::bigint as total_traces,
    (select count(*) from {{ ref('stg_spans') }})::bigint as total_spans,
    (select coalesce(sum(input_tokens), 0) + coalesce(sum(output_tokens), 0)
       from {{ ref('stg_spans') }})::bigint as total_tokens,
    (select avg(has_error::int) from traces)::double as trace_error_rate,
    (select quantile_cont(trace_duration_ms, 0.95) from traces)::double as p95_trace_duration_ms,
    (select max(end_time) from {{ ref('stg_spans') }}) as data_through
