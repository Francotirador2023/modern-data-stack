# Modern Data Stack Demo

Este proyecto demuestra una arquitectura de datos moderna utilizando **Apache Airflow**, **dBT** y **Postgres**, todo contenerizado con **Docker**.

## Arquitectura

- **Extract & Load (EL)**: Airflow orquesta la extracción de datos de la API de CoinGecko y la carga en crudo (Raw) a Postgres.
- **Transform (T)**: dBT transforma los datos crudos en modelos analíticos (Tablas de Hechos) dentro del Data Warehouse (Postgres).
- **Orquestación**: Todo el flujo es manejado por un DAG de Airflow.

## Estructura

- `dags/`: Contiene el DAG `crypto_etl_pipeline`.
- `dbt_project/`: Proyecto dBT con modelos Staging y Marts.
- `docker/`: Configuración de la imagen personalizada de Airflow (con dBT instalado).
- `docker-compose.yml`: Definición de servicios (Airflow, Postgres Metadata, Postgres Warehouse).

## Cómo ejecutar

1.  **Construir e iniciar la infraestructura**:
    ```bash
    docker-compose up --build -d
    ```
    *(La primera vez tardará unos minutos en construir la imagen y levantar los servicios).*

2.  **Acceder a Airflow**:
    - URL: http://localhost:8080
    - Usuario: `admin`
    - Contraseña: `admin`

3.  **Ejecutar el Pipeline**:
    - Busca el DAG `crypto_etl_pipeline`.
    - Actívalo (toggle ON) y haz clic en el botón "Play" (Trigger DAG).

4.  **Verificar Datos**:
    - Puedes conectarte a la base de datos `postgres-warehouse` en el puerto `5433`.
    - Credenciales: `warehouse_user` / `warehouse_password` / DB: `data_warehouse`.
    - Tablas generadas:
        - `raw.crypto_prices` (Datos crudos)
        - `analytics.fact_crypto_trends` (Datos transformados por dBT)

## Comandos Útiles

- Parar todo: `docker-compose down`
- Ver logs: `docker-compose logs -f`
