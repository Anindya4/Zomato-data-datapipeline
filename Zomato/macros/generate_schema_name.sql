{% macro generate_schema_name(custom_schema, node) -%}
    {%- if custom_schema is none-%}{{target.schema}}
    {%- else-%} {{custom_schema | trim}} {%- endif -%}
{%- endmacro -%}
