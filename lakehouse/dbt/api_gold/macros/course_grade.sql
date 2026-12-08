{% macro course_grade(value) -%}
case when regexp_like({{ value }}, '^([0-9]([.][0-9]*)?|[.][0-9]+|10([.]0*)?)$')
     then cast({{ value }} as decimal(20, 18)) end
{%- endmacro %}
