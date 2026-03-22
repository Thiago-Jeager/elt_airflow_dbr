# Proyecto ETL: Airflow + dbt - Análisis de Datos Climáticos

## 📋 Descripción del Proyecto

Este proyecto implementa un **pipeline ETL (Extract, Transform, Load)** completo que integra **Apache Airflow** y **dbt (data build tool)** para procesar y transformar datos climáticos. 

El flujo de trabajo:
1. **Ingesta de datos**: Carga datos climáticos desde un archivo CSV (datos climáticos de ciudades ecuatorianas)
2. **Transformación**: Aplica transformaciones usando dbt con modelos SQL y macros Jinja
3. **Modelado**: Genera modelos de staging y marts para análisis

### Caso de Uso

El proyecto procesa datos de temperatura y condiciones climáticas de ciudades ecuatorianas (Loja, Quito, Guayaquil, Cuenca), realizando:
- Limpieza y renormalización de datos en layer **staging**
- Conversión de temperaturas de Celsius a Fahrenheit
- Agregación de datos en layer **marts** para análisis ejecutivo

---

## 🛠️ Herramientas y Tecnologías

| Herramienta | Versión | Propósito |
|---|---|---|
| **Apache Airflow** | 2.8.1 | Orquestación de flujos de trabajo (DAGs) |
| **dbt (data build tool)** | Latest | Transformación de datos con SQL + Jinja |
| **PostgreSQL** | 13 | Base de datos relacional y datawarehouse |
| **Python** | 3.x | Lógica de tareas y scripting |
| **Docker** | Latest | Contenerización y orquestación de servicios |
| **Docker Compose** | 3.8 | Gestión multi-contenedor |

### Librerías Principales

```yaml
Python:
  - pandas: Manipulación de datos
  - requests: Llamadas HTTP a APIs
  - pyarrow: Formato de datos eficiente
  - tenacity: Reintentos automáticos (resiliencia)
  - dbt-postgres: Adaptador para PostgreSQL en dbt
```

---

## 📂 Estructura del Proyecto

```
taller_dbt/
├── docker-compose.yaml          # Configuración de servicios Docker
├── dags/                         # DAGs de Airflow
│   ├── dag_dbt_taller.py        # DAG principal - Pipeline ETL
│   ├── dag_ingesta_multiple.py  # DAG alternativo
│   └── data_lake/               # Almacenamiento local de datos
│       └── simple_weather/
│           ├── raw/             # Datos crudos
│           └── clean/           # Datos limpios
├── dbt/
│   ├── profiles.yml             # Configuración de conexiones dbt
│   └── proyecto_unl/            # Proyecto dbt principal
│       ├── dbt_project.yml       # Configuración del proyecto dbt
│       ├── models/              # Modelos SQL de dbt
│       │   ├── staging/         # Layer de limpieza (stg_clima.sql)
│       │   ├── marts/           # Layer de análisis (fct_resumen_clima.sql)
│       │   └── example/         # Modelos de ejemplo (deshabilitados)
│       ├── macros/              # Macros Jinja reutilizables
│       │   └── utils_temperatura.sql  # Macro para convertir C° a F°
│       ├── seeds/               # Datos estáticos (datos_clima.csv)
│       ├── tests/               # Tests de datos
│       └── target/              # Artefactos compilados de dbt
├── logs/                        # Logs de ejecución de Airflow
└── plugins/                     # Plugins personalizados de Airflow
```

---

## 🏗️ Arquitectura del Pipeline

```
┌─────────────────────────────────────────────────────────────┐
│                    APACHE AIRFLOW (DAG)                      │
│         dag_id: dag_dbt_taller                               │
└─────────────────────────────────────────────────────────────┘
                             │
                ┌────────────┼────────────┐
                ▼            ▼            ▼
        ┌────────────┐ ┌────────────┐ ┌────────────┐
        │ task 1:    │ │ task 2:    │ │ task 3:    │
        │ desplegar  │▶│ sembrar    │▶│ ejecutar   │
        │ código     │ │ datos      │ │ transf.   │
        │ (Jinja)    │ │ (dbt seed) │ │ (dbt run) │
        └────────────┘ └────────────┘ └────────────┘
                             │
                             ▼
                    ┌──────────────────┐
                    │   PostgreSQL     │
                    │  - Staging Data  │
                    │  - Fact Tables   │
                    └──────────────────┘
```

### Flujo Detallado

1. **Tarea 1: Desplegar Código dbt**
   - Genera dinámicamente los modelos SQL usando Jinja
   - Crea la estructura de carpetas de dbt
   - Instancia archivos: `stg_clima.sql`, `fct_resumen_clima.sql`, `sources.yml`

2. **Tarea 2: Sembrar Datos**
   - Ejecuta `dbt seed` para cargar datos desde `datos_clima.csv`
   - Persiste los datos en PostgreSQL

3. **Tarea 3: Ejecutar Transformaciones**
   - Ejecuta `dbt run` para generar modelos finales
   - Aplica macros Jinja (ej: convertir temperatura)
   - Materializa datos transformados como tablas SQL

---

## 🔧 Configuración de dbt

### Modelo Staging (stg_clima.sql)
```sql
WITH source AS (
    SELECT * FROM {{ source('raw_data', 'datos_clima') }}
)
SELECT 
    ciudad AS nombre_ciudad, 
    temperatura AS temp_celsius, 
    clima AS condicion_climatica 
FROM source
```

### Macro Jinja (utils_temperatura.sql)
```sql
{% macro celsius_a_fahrenheit(col) %}
ROUND(({{ col }} * 9.0 / 5.0) + 32.0, 2)
{% endmacro %}
```

### Modelo Marts (fct_resumen_clima.sql)
- Materializado como **TABLE** (persistencia)
- Usa bucles Jinja para generar columnas dinámicamente
- Convierte temperaturas con la macro
- Agrega datos por ciudad y tipo de clima

---

## 📋 Requisitos Previos

- **Docker** y **Docker Compose** instalados
- **Python 3.8+** (si ejecutar localmente sin Docker)
- **Git** (para control de versiones)
- Variable de entorno: `AIRFLOW_VAR_OPENWEATHER_API_KEY` (opcional)

---

## 🚀 Instalación y Ejecución

### 1. Clonar el repositorio
```bash
git clone <url-repositorio>
cd taller_dbt
```

### 2. Configurar variables de entorno
```bash
# Crear archivo .env (opcional)
export AIRFLOW_VAR_OPENWEATHER_API_KEY="tu_api_key"
```

### 3. Inicializar e iniciar los contenedores
```bash
# Inicializar la base de datos de Airflow
docker-compose up airflow-init

# Iniciar todos los servicios
docker-compose up -d
```

### 4. Acceder a la interfaz web
- **Airflow UI**: http://localhost:8080
- Usuario: `airflow`
- Contraseña: `airflow`

### 5. Ejecutar el DAG
1. En la interfaz de Airflow, buscar DAG `dag_dbt_taller`
2. Activar el DAG (toggle)
3. Trigger manual o esperar a su ejecución programada

### 6. Monitorear la ejecución
- Ver logs en tiempo real en la UI
- Revisar outputs en `/logs/dag_id=dag_dbt_taller/`

---

## 📊 Tablas Generadas

| Tabla | Layer | Descripción |
|---|---|---|
| `datos_clima` | Raw | Datos originales (CSV cargado) |
| `stg_clima` | Staging | Datos limpios y renormalizados |
| `fct_resumen_clima` | Marts | Tabla agregada para análisis |

### Ejemplo de Datos Finales
```
nombre_ciudad | temp_fahrenheit | dias_soleado | dias_nublado | ...
Loja          | 71.60           | 1            | 0            | ...
Quito         | 59.00           | 0            | 1            | ...
Guayaquil     | 86.00           | 1            | 0            | ...
Cuenca        | 64.40           | 0            | 0            | ...
```

---

## 🔄 Características Avanzadas

### 1. **Resiliencia con Tenacity**
- Reintentos automáticos en fallos de dbt
- Backoff exponencial (max 10 segundos entre intentos)
- Máximo 3 intentos por tarea

### 2. **Code Generation con Jinja**
- Modelos SQL generados dinámicamente
- Macros reutilizables
- Bucles for para crear columnas condicionales

### 3. **Validación de Datos en dbt**
- Tests en `tests/` (si están definidos)
- Documentación de modelos en `schema.yml`

---

## 📝 Logs y Debugging

### Ubicaciones de logs
```
logs/
  └── dag_id=dag_dbt_taller/
      └── run_id=manual__2026-03-21T032642...
          ├── task_id=desplegar_codigo_dbt
          ├── task_id=sembrar_datos
          └── task_id=ejecutar_transformaciones
```

### Comandos útiles para debugging
```bash
# Ver logs en vivo
docker-compose logs -f airflow-webserver

# Ejecutar dbt manualmente
docker-compose exec airflow-webserver dbt run -p proyecto_unl

# Generar documentación de dbt
docker-compose exec airflow-webserver dbt docs generate -p proyecto_unl
```

---

## 🔐 Seguridad

- **PostgreSQL**: Usuario `airflow` / contraseña `airflow` (cambiar en producción)
- **Airflow**: Autenticación básica habilitada
- **API Keys**: Utilizar variables de entorno para credenciales sensibles

---

## 📚 Referencias y Documentación

- [Apache Airflow Docs](https://airflow.apache.org/docs/)
- [dbt Documentation](https://docs.getdbt.com/)
- [Jinja2 Template Engine](https://jinja.palletsprojects.com/)
- [PostgreSQL Docs](https://www.postgresql.org/docs/)
- [Docker Compose Reference](https://docs.docker.com/compose/compose-file/)

---

## 🤝 Contribuciones

Este proyecto es parte del curso de **Diseño de Procesos ETL en Data Science** de la Universidad Nacional de Loja (UNL).

---

## 📄 Licencia

Proyecto académico - UNL © 2026

---

## 👤 Autor

Desarrollado como taller práctico de integración Airflow + dbt para procesamiento de datos climáticos.

**Última actualización**: Marzo 2026
