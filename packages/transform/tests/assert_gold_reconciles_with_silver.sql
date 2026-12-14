-- Gold re-aggregates Silver without losing or inventing anything: span, error, token and cost
-- totals in gold_hourly_metrics, and trace counts in gold_traces_summary, equal Silver's.
with silver as (
    select
        count(*) as n_spans,
        count(*) filter (where status <> 'OK') as n_errors,
        coalesce(sum(input_tokens), 0) as input_tokens,
        coalesce(sum(output_tokens), 0) as output_tokens,
        round(coalesce(sum(estimated_cost_usd), 0), 6) as cost_usd,
        count(distinct trace_id) as n_traces
    from {{ ref('stg_spans') }}
),

gold as (
    select
        sum(n_spans) as n_spans,
        sum(n_errors) as n_errors,
        sum(input_tokens) as input_tokens,
        sum(output_tokens) as output_tokens,
        round(sum(cost_usd), 6) as cost_usd,
        (select count(*) from {{ ref('gold_traces_summary') }}) as n_traces
    from {{ ref('gold_hourly_metrics') }}
)

select silver.*, gold.*
from silver, gold
where silver.n_spans <> gold.n_spans
    or silver.n_errors <> gold.n_errors
    or silver.input_tokens <> gold.input_tokens
    or silver.output_tokens <> gold.output_tokens
    or silver.cost_usd <> gold.cost_usd
    or silver.n_traces <> gold.n_traces
