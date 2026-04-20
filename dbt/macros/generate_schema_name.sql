-- =============================================================================
-- dbt Macro: generate_schema_name
-- Author: Sekouna KABA
-- Description: Custom macro for generating database-qualified schema names.
--              Supports zone-aware schema routing (raw, curated, staging, marts)
--              and environment-specific suffixes.
-- =============================================================================

{% macro generate_schema_name(custom_schema_name, node) %}
    {#
        Generate a fully qualified schema name based on:
        1. The custom schema name (from model config)
        2. The target (dev/staging/prod)
        3. The node type (source vs model)

        For sources: uses the source database directly
        For models: appends the schema name to the analytics database
    #}

    {% set target_name = target.name %}
    {% set default_database = var('analytics_database', 'datalake_analytics_dev') %}

    {# Sources keep their original database and schema #}
    {% if node.resource_type == 'source' %}
        {{ node.database }}.{{ node.schema }}
    {% elif node.resource_type == 'seed' %}
        {{ default_database }}.{{ custom_schema_name }}
    {% elif node.resource_type == 'snapshot' %}
        {{ default_database }}.{{ custom_schema_name }}
    {% else %}
        {#
            For models, construct the qualified name.
            If custom_schema_name contains a dot, it's already qualified.
        #}
        {% if '.' in custom_schema_name %}
            {{ custom_schema_name }}
        {% else %}
            {{ default_database }}.{{ custom_schema_name }}
        {% endif %}
    {% endif %}

{% endmacro %}


{# =============================================================================
   Macro: get_database_for_zone
   Returns the Glue database name for a given data lake zone.
   ============================================================================= #}

{% macro get_database_for_zone(zone) %}
    {% set zone_databases = {
        'raw': var('raw_database', 'datalake_raw_dev'),
        'curated': var('curated_database', 'datalake_curated_dev'),
        'analytics': var('analytics_database', 'datalake_analytics_dev')
    } %}
    {{ zone_databases.get(zone, var('analytics_database')) }}
{% endmacro %}


{# =============================================================================
   Macro: get_s3_path_for_zone
   Returns the S3 path for a given data lake zone.
   ============================================================================= #}

{% macro get_s3_path_for_zone(zone, table_name) %}
    {% set account_id = target.get('account_id', 'XXXXXXXXXXXX') %}
    {% set region = target.get('region', 'eu-west-1') %}
    {% set env_suffix = target.name %}
    s3://datalake-{{ env_suffix }}-{{ account_id }}-{{ zone }}/{{ table_name }}/
{% endmacro %}


{# =============================================================================
   Macro: current_partition_filter
   Generates a WHERE clause filter for the current processing period.
   ============================================================================= #}

{% macro current_partition_filter(date_column='order_date', lookback_days=0) %}
    {% set proc_date = var('processing_date', run_started_at.strftime('%Y-%m-%d')) %}
    {% if lookback_days > 0 %}
        {{ date_column }} >= DATE_ADD('day', -{{ lookback_days }}, DATE '{{ proc_date }}')
        AND {{ date_column }} <= DATE '{{ proc_date }}'
    {% else %}
        {{ date_column }} = DATE '{{ proc_date }}'
    {% endif %}
{% endmacro %}


{# =============================================================================
   Macro: pct_null
   Computes the percentage of null values for a column.
   ============================================================================= #}

{% macro pct_null(column_name) %}
    (COUNT(*) - COUNT({{ column_name }})) * 100.0 / COUNT(*)
{% endmacro %}
