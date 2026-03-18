{% macro normalize_text(expr) -%}
    regexp_replace(lower(trim({{ expr }})), '\\s+', ' ')
{%- endmacro %}
