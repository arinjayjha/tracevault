-- Two prices valid at the same instant for one model would multiply Silver rows in the join.
select a.provider, a.model_name, a.valid_from, b.valid_from as overlapping_valid_from
from {{ ref('model_pricing') }} as a
inner join {{ ref('model_pricing') }} as b
    on a.provider = b.provider
        and a.model_name = b.model_name
        and a.valid_from < b.valid_from
        and (a.valid_to is null or a.valid_to > b.valid_from)
