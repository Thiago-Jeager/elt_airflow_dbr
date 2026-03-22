{{ config(materialized='table') }}
WITH c AS (
    SELECT * FROM {{ ref('stg_clima') }}
),
     a AS (
    SELECT * FROM {{ ref('stg_calidad_aire') }}
)

SELECT
    c.nombre_ciudad,
    c.temp_celsius,
    {{ celsius_a_fahrenheit('c.temp_celsius') }} AS temp_fahrenheit,
    c.condicion_climatica,
    a.indice_ica,
    a.particulas_pm25,
    {{ clasificacion_calidad_aire('a.indice_ica') }} AS categoria_calidad_aire
FROM c
LEFT JOIN a ON c.nombre_ciudad = a.nombre_ciudad
