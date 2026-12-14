-- Robust modified Z-scores per agent x hour x metric (plan §6, Gold 5):
--   z = 0.6745 * (x - median) / greatest(MAD, floor), over the previous 24 hours, excluding
--   the current one. Scored only when the hour has >= 10 traces and the window >= 12 hours.
--   Floors: error rate 0.02, p95 duration and cost per trace 5% of the window median.
-- Why the floor and the absolute error-rate rule: a healthy agent's error rate is mostly 0, so
-- median and MAD are both 0 and a jump to 35% would otherwise divide by zero or never be scored.
--
-- Flagging rules, tuned on the seeded 30-day data (docs/versions.md, Stage 4):
--   * Only degradations are flagged (z > threshold): a faster or cheaper hour is not an incident.
--     z_score keeps its sign.
--   * p95 duration also needs the hour's MEDIAN duration at >= 2x its own 24 h baseline. Without
--     it, two or three traces that hit a 30 s tool timeout and then succeeded on retry push the
--     p95 of a 25-trace hour up 3-5x (about 9 false alarms a month). A real latency incident
--     slows the whole distribution; those chance clusters leave the median where it was.
--   * Error rate needs at least 3 failed traces in the hour, by either rule: one failure in a
--     quiet hour (1/14 = 7%) is not an incident.
{% set z_threshold = 3.5 %}
{% set min_traces = 10 %}
{% set min_baseline_hours = 12 %}
{% set min_p50_ratio = 2.0 %}
{% set min_failed_traces = 3 %}
{% set error_rate_jump = 0.05 %}

with hourly as (
    select
        *,
        median(p50_duration_ms) over prior_day as baseline_p50_duration_ms
    from {{ ref('int_agent_hourly') }}
    window prior_day as (
        partition by agent_name
        order by hour
        range between interval 24 hours preceding and interval 1 hour preceding
    )
),

long as (
    select
        agent_name, hour, n_traces, n_failed_traces,
        p50_duration_ms / nullif(baseline_p50_duration_ms, 0) as p50_ratio,
        'p95_duration_ms' as metric, p95_duration_ms as value
    from hourly
    union all
    select
        agent_name, hour, n_traces, n_failed_traces, null as p50_ratio,
        'error_rate' as metric, error_rate as value
    from hourly
    union all
    select
        agent_name, hour, n_traces, n_failed_traces, null as p50_ratio,
        'cost_per_trace' as metric, cost_per_trace as value
    from hourly
),

windowed as (
    select
        *,
        median(value) over prior_day as baseline_median,
        mad(value) over prior_day as baseline_mad,
        count(*) over prior_day as baseline_hours
    from long
    window prior_day as (
        partition by agent_name, metric
        order by hour
        range between interval 24 hours preceding and interval 1 hour preceding
    )
),

scored as (
    select
        *,
        case metric when 'error_rate' then 0.02 else 0.05 * baseline_median end as mad_floor
    from windowed
    where n_traces >= {{ min_traces }} and baseline_hours >= {{ min_baseline_hours }}
),

z as (
    select
        *,
        0.6745 * (value - baseline_median)
        / nullif(greatest(baseline_mad, mad_floor), 0) as z_score
    from scored
),

ruled as (
    select
        *,
        coalesce(z_score > {{ z_threshold }}, false) as z_exceeded,
        value - baseline_median > {{ error_rate_jump }} as rate_jumped
    from z
),

flagged as (
    select
        *,
        case metric
            when 'p95_duration_ms'
                then z_exceeded and coalesce(p50_ratio >= {{ min_p50_ratio }}, false)
            when 'error_rate'
                then n_failed_traces >= {{ min_failed_traces }} and (z_exceeded or rate_jumped)
            else z_exceeded
        end as is_anomaly
    from ruled
)

select
    agent_name,
    hour,
    metric,
    n_traces,
    n_failed_traces,
    value,
    baseline_median,
    baseline_mad,
    baseline_hours,
    p50_ratio,
    z_score,
    is_anomaly,
    case
        when not is_anomaly then null
        when z_exceeded then 'MODIFIED_Z'
        else 'ERROR_RATE_JUMP'
    end as rule
from flagged
