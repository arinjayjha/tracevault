-- The traces whose spans are exported (plan §6, Gold 3): the 1,000 most recent complete traces
-- plus every trace an anomaly points at, so an anomaly link always opens a waterfall.
with recent as (
    select trace_id
    from {{ ref('int_traces') }}
    where is_complete
    order by start_time desc, trace_id asc
    limit 1000
),

anomalous as (
    select trace_id
    from {{ ref('gold_anomalies') }}
    where trace_id is not null
)

select trace_id from recent
union
select trace_id from anomalous
