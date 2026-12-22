{% macro generate_schema_name(custom_schema_name, node) -%}

    {%- set default_schema = target.schema -%}
    {%- if custom_schema_name is none -%}

        {{ default_schema }}

    {%- elif target.name == 'prod' and custom_schema_name | trim == 'dbt_staging' -%}

        prod_dbt_staging

    {%- elif target.name == 'prod' -%}

        {{ custom_schema_name | trim }}

    {%- else -%}

        test_{{ custom_schema_name | trim }}

    {%- endif -%}

{%- endmacro %}