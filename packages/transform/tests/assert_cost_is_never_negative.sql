select event_id, estimated_cost_usd
from {{ ref('stg_spans') }}
where estimated_cost_usd < 0
