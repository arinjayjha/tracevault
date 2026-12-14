-- Contract-enforced at ingest, re-checked in Silver: end_time >= start_time.
select event_id, start_time, end_time
from {{ ref('stg_spans') }}
where end_time < start_time
