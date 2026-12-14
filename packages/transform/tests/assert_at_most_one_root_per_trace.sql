-- At most one root span per trace attempt. A root may be retried (attempt > 1), so roots are
-- counted per attempt: two attempt-1 roots in one trace mean two runs were merged into one id.
select trace_id, attempt, count(*) as n_roots
from {{ ref('stg_spans') }}
where parent_span_id is null
group by trace_id, attempt
having count(*) > 1
