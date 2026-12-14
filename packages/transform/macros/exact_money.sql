{#- Order-independent money aggregates. A SUM/AVG over DOUBLE depends on the order rows are
    added in, and an incremental Silver stores rows in a different physical order than a full
    rebuild, so Gold would differ in the last bits (the incremental-equivalence test caught it).
    Summing DECIMAL(18, 10) is exact (DuckDB widens the sum to DECIMAL(38, 10)); 1e-10 USD is
    far below any price granularity. -#}
{% macro sum_usd(expr) -%}
    sum(({{ expr }})::decimal(18, 10))::double
{%- endmacro %}

{% macro avg_usd(expr) -%}
    avg(({{ expr }})::decimal(18, 10))::double
{%- endmacro %}
