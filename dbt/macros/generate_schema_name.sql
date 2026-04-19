{#-
  Override default schema generation so:
    - models with `+schema: stg` land in database `stg`
    - models with `+schema: intermediate` land in `intermediate`
    - models with `+schema: marts` land in `marts`
    - when a model's config includes `organization_id`, the schema becomes
      `mart_organization_{id}` so each Org's marts are isolated.

  This replaces dbt's default "target.schema + _ + custom_schema" pattern,
  which produces noisy names like `default_marts`.
-#}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- set org_id = node.config.get('organization_id') -%}
  {%- if org_id is not none -%}
      mart_organization_{{ org_id }}
  {%- elif custom_schema_name is none -%}
      {{ target.schema }}
  {%- else -%}
      {{ custom_schema_name | trim }}
  {%- endif -%}
{%- endmacro %}
