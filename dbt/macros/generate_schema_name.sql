{# Use the configured schema as it is (iot_vnf), not "<target schema>_iot_vnf". #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name if custom_schema_name else target.schema }}
{%- endmacro %}
