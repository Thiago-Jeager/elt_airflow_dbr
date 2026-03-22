
  create view "db_warehouse"."public"."stg_calidad_aire__dbt_tmp"
    
    
  as (
    WITH source AS (
    SELECT * FROM "db_warehouse"."public"."calidad_aire"
)
SELECT
    ciudad_id AS nombre_ciudad,
    indice_ica,
    particulas_pm25
FROM source
  );