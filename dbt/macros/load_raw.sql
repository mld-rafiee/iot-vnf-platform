{#
  Loads new Parquet files from the volume into the raw tables:
    dbt run-operation load_raw
  COPY INTO skips files it has loaded before, so running it again loads only
  new hours. The tables take their columns from the files (mergeSchema).
#}
{% macro load_raw() %}
  {% for table in ["vnf_measurements_1s", "chain_delay_1s", "vnf_hop_1s"] %}
    {% do run_query("CREATE TABLE IF NOT EXISTS workspace.iot_vnf.raw_" ~ table) %}
    {% set result = run_query(
        "COPY INTO workspace.iot_vnf.raw_" ~ table ~
        " FROM '/Volumes/workspace/iot_vnf/landing/" ~ table ~ "/'" ~
        " FILEFORMAT = PARQUET" ~
        " FORMAT_OPTIONS ('mergeSchema' = 'true')" ~
        " COPY_OPTIONS ('mergeSchema' = 'true')") %}
    {% do log("raw_" ~ table ~ ": " ~ result.rows[0] | list, info=True) %}
  {% endfor %}
{% endmacro %}
