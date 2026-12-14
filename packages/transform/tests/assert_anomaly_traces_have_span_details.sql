-- Every trace an anomaly points at has its spans exported, so an anomaly link in any part of the
-- 30 days opens a waterfall (plan §6, Gold 3).
select anomalies.anomaly_id, anomalies.trace_id
from {{ ref('gold_anomalies') }} as anomalies
left join {{ ref('gold_traces_summary') }} as traces on anomalies.trace_id = traces.trace_id
where anomalies.trace_id is not null
    and (
        not coalesce(traces.has_span_details, false)
        or not exists (
            select 1 from {{ ref('gold_trace_spans') }} as spans
            where spans.trace_id = anomalies.trace_id
        )
    )
