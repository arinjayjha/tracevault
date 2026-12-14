-- Trace structure: in every trace Gold calls complete, each non-root span's parent_span_id is a
-- span of the same trace. (Incomplete traces are exempt: when a middle span lands in the DLQ
-- its children are orphaned, and that is exactly what is_complete = false records.)
select spans.trace_id, spans.span_id, spans.parent_span_id
from {{ ref('stg_spans') }} as spans
inner join {{ ref('gold_traces_summary') }} as traces
    on spans.trace_id = traces.trace_id and traces.is_complete
where spans.parent_span_id is not null
    and not exists (
        select 1
        from {{ ref('stg_spans') }} as parent
        where parent.trace_id = spans.trace_id and parent.span_id = spans.parent_span_id
    )
