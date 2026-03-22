
  
    

  create  table "db_warehouse"."public"."fct_clima_y_aire__dbt_tmp"
  
  
    as
  
  (
    
WITH c AS (
    SELECT * FROM "db_warehouse"."public"."stg_clima"
),
     a AS (
    SELECT * FROM "db_warehouse"."public"."stg_calidad_aire"
)

SELECT
    c.nombre_ciudad,
    c.temp_celsius,
    
ROUND((c.temp_celsius * 9.0 / 5.0) + 32.0, 2)
 AS temp_fahrenheit,
    c.condicion_climatica,
    a.indice_ica,
    a.particulas_pm25,
    
CASE
    WHEN a.indice_ica <= 50 THEN 'Bueno'
    WHEN a.indice_ica <= 100 THEN 'Moderado'
    ELSE 'Dañino'
END
 AS categoria_calidad_aire
FROM c
LEFT JOIN a ON c.nombre_ciudad = a.nombre_ciudad
  );
  