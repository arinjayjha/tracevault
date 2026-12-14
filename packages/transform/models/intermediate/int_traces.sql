-- One row per trace, from Silver spans. Rebuilt in full every run (it depends on other rows
-- of the trace, which an append-only model can't correct when a late span arrives).
--   final_status: the root span's status (a retried-then-OK call ends OK), null without a root.
--   is_complete:  the root arrived AND every span's parent is present. A root alone is not
--                 enough: when a middle span lands in the DLQ its children are orphaned.
--   is_runaway_loop: the same tool called >= 5 times under one parent span.
with spans as (
    select * from {{ ref('stg_spans') }}
),

roots as (
    select trace_id, status as final_status
    from spans
    where parent_span_id is null
    qualify row_number() over (partition by trace_id order by end_time desc, event_id asc) = 1
),

orphaned as (
    select distinct child.trace_id
    from spans as child
    where child.parent_span_id is not null
        and not exists (
            select 1 from spans as parent
            where parent.trace_id = child.trace_id and parent.span_id = child.parent_span_id
        )
),

loops as (
    select trace_id, max(n_calls) as max_tool_repeats, arg_max(tool_name, n_calls) as loop_tool
    from (
        select trace_id, parent_span_id, tool_name, count(*) as n_calls
        from spans
        where span_type = 'TOOL_CALL'
        group by all
        having count(*) >= 5
    )
    group by trace_id
),

agg as (
    select
        trace_id,
        min(agent_name) as agent_name,
        min(session_id) as session_id,
        min(start_time) as start_time,
        max(end_time) as end_time,
        count(*) as n_spans,
        count(*) filter (where span_type = 'LLM_CALL') as n_llm_calls,
        count(*) filter (where span_type = 'TOOL_CALL') as n_tool_calls,
        count(*) filter (where is_retry) as n_retries,
        count(*) filter (where status <> 'OK') as n_failed_spans,
        count(*) filter (where cost_status = 'UNPRICED') as unpriced_spans,
        coalesce({{ sum_usd('estimated_cost_usd') }}, 0) as total_cost_usd,
        coalesce(sum(input_tokens), 0)::bigint as input_tokens,
        coalesce(sum(output_tokens), 0)::bigint as output_tokens,
        coalesce(sum(cached_input_tokens), 0)::bigint as cached_input_tokens,
        coalesce(sum(reasoning_tokens), 0)::bigint as reasoning_tokens,
        list_sort(list_distinct(list(model_name) filter (where model_name is not null)))
            as models_used
    from spans
    group by trace_id
)

select
    agg.trace_id,
    agg.agent_name,
    agg.session_id,
    agg.start_time,
    agg.end_time,
    date_diff('millisecond', agg.start_time, agg.end_time) as duration_ms,
    roots.final_status,
    roots.trace_id is not null and orphaned.trace_id is null as is_complete,
    loops.trace_id is not null as is_runaway_loop,
    loops.loop_tool,
    loops.max_tool_repeats,
    agg.n_spans,
    agg.n_llm_calls,
    agg.n_tool_calls,
    agg.n_retries,
    agg.n_failed_spans,
    agg.unpriced_spans,
    agg.total_cost_usd,
    agg.input_tokens,
    agg.output_tokens,
    agg.cached_input_tokens,
    agg.reasoning_tokens,
    agg.models_used
from agg
left join roots on agg.trace_id = roots.trace_id
left join orphaned on agg.trace_id = orphaned.trace_id
left join loops on agg.trace_id = loops.trace_id
