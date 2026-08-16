{#
  Override of the adapters' location_clause macro.

  The stock dbt-databricks macro only supports `location_root` and always
  appends the model name to it. This override adds support for an explicit
  `location` model config, used verbatim as the table location. When
  `location` is not set, it falls back to the stock behavior of whichever
  adapter is active: dbt-spark calls location_clause() with no arguments
  and dispatches, dbt-databricks calls it with a relation argument.
#}
{% macro location_clause(relation=none) %}
  {%- set explicit_location = config.get('location') -%}
  {%- if explicit_location is not none -%}
    location '{{ explicit_location }}'
  {%- elif relation is none -%}
    {{ adapter.dispatch('location_clause', 'dbt')() }}
  {%- elif relation.catalog_type is not none -%}
    {%- if relation.location is not none -%}
    location '{{ relation.location }}{% if is_incremental() %}_tmp{% endif %}'
    {%- endif -%}
  {%- else -%}
    {%- set location_root = config.get('location_root', validator=validation.any[basestring]) -%}
    {%- set file_format = adapter.resolve_file_format(config) -%}
    {%- if location_root is not none -%}
      {%- set model_path = adapter.compute_external_path(config, model, is_incremental()) %}
    location '{{ model_path }}'
    {%- elif (not relation.is_hive_metastore()) and file_format != 'delta' -%}
      {{ exceptions.raise_compiler_error(
          'Incompatible configuration: `location_root` must be set when using a non-delta file format with Unity Catalog'
      ) }}
    {%- endif %}
  {%- endif %}
{%- endmacro -%}
