-- v2 token breakdowns are subsets: cached of input, reasoning of output.
select event_id, input_tokens, cached_input_tokens, output_tokens, reasoning_tokens
from {{ ref('stg_spans') }}
where cached_input_tokens > input_tokens
    or reasoning_tokens > output_tokens
