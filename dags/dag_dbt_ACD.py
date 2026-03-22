import os
import subprocess
from datetime import datetime
from airflow.decorators import dag, task
from tenacity import retry, stop_after_attempt, wait_exponential


# ==========================================
# 1. FUNCIÓN DE RESILIENCIA (TENACITY)
# ==========================================
@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=2, max=10))
def ejecutar_dbt_resiliente(comando: str, directorio: str):

    print(f"Ejecutando: {comando} en {directorio}")

    resultado = subprocess.run(
        comando, cwd=directorio, shell=True, capture_output=True, text=True
    )
    if resultado.returncode != 0:
        print(f"Error dbt:\n{resultado.stderr}\n{resultado.stdout}")
        raise Exception(f"Fallo en: {comando}")

    print(f"Éxito:\n{resultado.stdout}")
    return True


# ==========================================
# 2. DEFINICIÓN DEL DAG (TASKFLOW API)
# ==========================================
@dag(
    dag_id="dag_dbt_ACD",
    description="Generación y ejecución dinámica de dbt con Jinja y Tenacity",
    schedule_interval=None,
    start_date=datetime(2026, 2, 10),
    catchup=False,
    tags=["ETL", "dbt", "Jinja", "UNL"],
)
def taller_semana10_flujo():

    DBT_DIR = "/opt/airflow/dbt/proyecto_unl"

    # TAREA 1: Generar toda la estructura y código SQL con Jinja dinámicamente
    @task
    def desplegar_codigo_dbt():
        # Definir rutas
        dirs = {
            "staging": os.path.join(DBT_DIR, "models", "staging"),
            "marts": os.path.join(DBT_DIR, "models", "marts"),
            "macros": os.path.join(DBT_DIR, "macros"),
            "seeds": os.path.join(DBT_DIR, "seeds"),
        }

        # Crear directorios si no existen
        for d in dirs.values():
            os.makedirs(d, exist_ok=True)

        # 1. Crear Semilla (CSV)
        with open(os.path.join(dirs["seeds"], "calidad_aire.csv"), "w") as f:
            f.write(
                "ciudad_id,indice_ica,particulas_pm25\nLoja,45,12.5\nQuito,110,35.2\nGuayaquil,85,25.0\nCuenca,55,15.1\n"
            )

        # 2. Crear sources.yml
        with open(os.path.join(dirs["staging"], "sources.yml"), "w") as f:
            f.write("version: 2\nsources:\n  - name: raw_data\n    schema: public\n    tables:\n      - name: datos_clima\n      - name: calidad_aire\n")

        # 3. Crear modelo stg_clima.sql


        # 4. Crear modelo stg_calidad_aire.sql
        with open(os.path.join(dirs["staging"], "stg_calidad_aire.sql"), "w") as f:
            f.write(
                """WITH source AS (
    SELECT * FROM {{ source('raw_data', 'calidad_aire') }}
)
SELECT
    ciudad_id AS nombre_ciudad,
    indice_ica,
    particulas_pm25
FROM source
"""
            )

        # 5. Crear macros Jinja
#        with open(os.path.join(dirs["macros"], "utils_temperatura.sql"), "w") as f:
#            f.write(
#                """{% macro celsius_a_fahrenheit(col) %}
#ROUND(({{ col }} * 9.0 / 5.0) + 32.0, 2)
#{% endmacro %}
#"""
#            )

        with open(os.path.join(dirs["macros"], "clasificacion_aire.sql"), "w") as f:
            f.write(
                """{% macro clasificacion_calidad_aire(indice) %}
CASE
    WHEN {{ indice }} <= 50 THEN 'Bueno'
    WHEN {{ indice }} <= 100 THEN 'Moderado'
    ELSE 'Dañino'
END
{% endmacro %}
"""
            )

        # 6. Crear modelo marts fct_resumen_clima

        # 7. Crear modelo marts fct_clima_y_aire
        with open(os.path.join(dirs["marts"], "fct_clima_y_aire.sql"), "w") as f:
            f.write(
                """{{ config(materialized='table') }}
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
"""
            )

        print("Archivos dbt creados exitosamente mediante Python.")
        print("Archivos dbt creados exitosamente mediante Python.")

    # TAREA 2: Sembrar datos
    @task
    def sembrar_datos():
        ejecutar_dbt_resiliente("dbt seed", DBT_DIR)

    # TAREA 3: Ejecutar Transformaciones
    @task
    def ejecutar_transformaciones():
        ejecutar_dbt_resiliente("dbt run", DBT_DIR)

    # ==========================================
    # LINAJE DE TAREAS (DEPENDENCIAS)
    # ==========================================
    desplegar_codigo_dbt() >> sembrar_datos() >> ejecutar_transformaciones()


# Instanciar el DAG
dag_principal = taller_semana10_flujo()
