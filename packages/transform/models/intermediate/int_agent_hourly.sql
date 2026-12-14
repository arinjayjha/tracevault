-- Agent x hour, trace-level metrics over complete traces (by trace start hour). Feeds the
-- statistical anomaly detector. Metrics are DOUBLE before any windowing: DuckDB returns
-- DECIMAL for decimal literals, and median()/mad() over DECIMAL behave differently.
select
    agent_name,
    date_trunc('hour', start_time) as hour,
    count(*) as n_traces,
    count(*) filter (where final_status <> 'OK') as n_failed_traces,
    quantile_cont(duration_ms, 0.50)::double as p50_duration_ms,
    quantile_cont(duration_ms, 0.95)::double as p95_duration_ms,
    avg((final_status <> 'OK')::int)::double as error_rate,
    {{ avg_usd('total_cost_usd') }} as cost_per_trace
from {{ ref('int_traces') }}
where is_complete
group by all
