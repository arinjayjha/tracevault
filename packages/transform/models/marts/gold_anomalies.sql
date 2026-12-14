-- Gold 5: one feed, three detectors.
--   STATISTICAL   flagged agent-hours from int_hourly_anomaly_scores, each with the example
--                 trace that best shows it (slowest / latest failed / most expensive).
--   RUNAWAY_LOOP  one row per trace that called the same tool >= 5 times under one parent.
--   COST_OUTLIER  a complete trace costing more than 2x its agent's p99 over the 30 days up to
--                 the newest data. (Plan §6 says "above p99"; that flags 1% of traces by
--                 construction, ~20 a day of noise. See docs/versions.md, Stage 4.)
-- anomaly_id is an md5 of the row's natural key, so it is stable across full rebuilds.
with traces as (
    select * from {{ ref('int_traces') }}
),

flagged_hours as (
    select * from {{ ref('int_hourly_anomaly_scores') }}
    where is_anomaly
),

hour_traces as (
    select
        flagged_hours.agent_name,
        flagged_hours.hour,
        flagged_hours.metric,
        traces.trace_id
    from flagged_hours
    inner join traces
        on flagged_hours.agent_name = traces.agent_name
            and date_trunc('hour', traces.start_time) = flagged_hours.hour
            and traces.is_complete
            and (flagged_hours.metric <> 'error_rate' or traces.final_status <> 'OK')
    qualify row_number() over (
            partition by flagged_hours.agent_name, flagged_hours.hour, flagged_hours.metric
            order by
                case flagged_hours.metric
                    when 'p95_duration_ms' then traces.duration_ms::double
                    when 'cost_per_trace' then traces.total_cost_usd
                    else epoch_ms(traces.start_time)::double
                end desc,
                traces.trace_id
        ) = 1
),

statistical as (
    select
        'STATISTICAL' as anomaly_type,
        f.agent_name,
        f.hour as detected_at,
        f.metric,
        f.value,
        f.baseline_median as baseline,
        f.baseline_mad,
        f.z_score,
        f.n_traces,
        f.rule,
        ht.trace_id,
        null::varchar as tool_name,
        printf(
            '%s: %s %s vs 24 h median %s (z = %.1f, %d traces)',
            f.agent_name,
            case f.metric
                when 'p95_duration_ms' then 'p95 trace duration'
                when 'error_rate' then 'trace error rate'
                else 'cost per trace'
            end,
            case f.metric
                when 'error_rate' then printf('%.1f%%', 100 * f.value)
                when 'cost_per_trace' then printf('$%.4f', f.value)
                else printf('%.1f s', f.value / 1000)
            end,
            case f.metric
                when 'error_rate' then printf('%.1f%%', 100 * f.baseline_median)
                when 'cost_per_trace' then printf('$%.4f', f.baseline_median)
                else printf('%.1f s', f.baseline_median / 1000)
            end,
            f.z_score,
            f.n_traces
        ) as description
    from flagged_hours as f
    left join hour_traces as ht
        on f.agent_name = ht.agent_name and f.hour = ht.hour and f.metric = ht.metric
),

runaway as (
    select
        'RUNAWAY_LOOP' as anomaly_type,
        agent_name,
        start_time as detected_at,
        'tool_repeats' as metric,
        max_tool_repeats::double as value,
        null::double as baseline,
        null::double as baseline_mad,
        null::double as z_score,
        null::bigint as n_traces,
        'SAME_TOOL_UNDER_ONE_PARENT' as rule,
        trace_id,
        loop_tool as tool_name,
        printf(
            '%s: %s called %d times under one parent span',
            agent_name, loop_tool, max_tool_repeats
        ) as description
    from traces
    where is_runaway_loop
),

data_through as (
    select max(end_time) as data_through from traces
),

cost_window as (
    select
        traces.agent_name,
        quantile_cont(traces.total_cost_usd, 0.99) as p99_cost,
        count(*) as n_traces
    from traces
    cross join data_through
    where traces.is_complete
        and traces.start_time >= data_through.data_through - interval 30 days
    group by traces.agent_name
),

cost_outliers as (
    select
        'COST_OUTLIER' as anomaly_type,
        traces.agent_name,
        traces.start_time as detected_at,
        'trace_cost_usd' as metric,
        traces.total_cost_usd as value,
        cost_window.p99_cost as baseline,
        null::double as baseline_mad,
        null::double as z_score,
        cost_window.n_traces,
        'ABOVE_2X_AGENT_P99_30D' as rule,
        traces.trace_id,
        null::varchar as tool_name,
        printf(
            '%s: trace cost $%.4f, %.1fx the agent''s 30-day p99 ($%.4f)',
            traces.agent_name, traces.total_cost_usd,
            traces.total_cost_usd / cost_window.p99_cost, cost_window.p99_cost
        ) as description
    from traces
    inner join cost_window on traces.agent_name = cost_window.agent_name
    where traces.is_complete and traces.total_cost_usd > 2 * cost_window.p99_cost
),

unioned as (
    select * from statistical
    union all
    select * from runaway
    union all
    select * from cost_outliers
)

select
    md5(concat_ws(
        '|', anomaly_type, agent_name, epoch_ms(detected_at)::varchar, metric,
        coalesce(trace_id, '')
    )) as anomaly_id,
    anomaly_type,
    agent_name,
    detected_at,
    metric,
    value::double as value,
    baseline::double as baseline,
    baseline_mad::double as baseline_mad,
    z_score::double as z_score,
    n_traces::bigint as n_traces,
    rule,
    trace_id,
    tool_name,
    description
from unioned
