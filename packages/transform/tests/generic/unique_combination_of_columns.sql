{#- Grain test: no two rows share the same values in `columns`. GROUP BY treats NULLs as equal,
    so a null model_name (non-LLM spans) is still one group per hour and agent. -#}
{% test unique_combination_of_columns(model, columns) %}
select {{ columns | join(', ') }}, count(*) as n_rows
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
