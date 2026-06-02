{% macro generate_audit_columns() %}
    current_timestamp()::timestamp_ntz as sys_created_at,
    coalesce(
        '{{ var("pipeline_run_id", none) }}',
        'manual-run-' || current_timestamp()::string
    ) as sys_run_id
{% endmacro %}
