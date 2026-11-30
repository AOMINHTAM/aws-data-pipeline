{% macro cross_db_datediff_days(start_expr, end_expr) -%}
{%- if target is defined and target.type == 'duckdb' -%}
datediff('day', {{ start_expr }}, {{ end_expr }})
{%- else -%}
datediff(day, {{ start_expr }}, {{ end_expr }})
{%- endif -%}
{%- endmacro %}

{% macro cross_db_dateadd_days(days_offset, ts_expr) -%}
{%- if target is defined and target.type == 'duckdb' -%}
({{ ts_expr }} + ({{ days_offset }}) * interval '1 day')
{%- else -%}
dateadd(day, {{ days_offset }}, {{ ts_expr }})
{%- endif -%}
{%- endmacro %}
