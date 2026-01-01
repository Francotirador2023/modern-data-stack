from datetime import datetime, timedelta
import json
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

default_args = {
    'owner': 'jony',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def extract_data(**kwargs):
    url = "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum&vs_currencies=usd&include_last_updated_at=true"
    response = requests.get(url)
    data = response.json()
    # Add timestamp for batch identification
    data['extraction_timestamp'] = datetime.now().isoformat()
    return data

def load_data(ti, **kwargs):
    data = ti.xcom_pull(task_ids='extract_data')
    hook = PostgresHook(postgres_conn_id='postgres_warehouse')
    
    # Flatten data for insertion
    rows = []
    extraction_ts = data.pop('extraction_timestamp')
    for coin, details in data.items():
        rows.append((
            coin, 
            details['usd'], 
            datetime.fromtimestamp(details['last_updated_at']), 
            extraction_ts
        ))
    
    hook.insert_rows(
        table='raw.crypto_prices',
        rows=rows,
        target_fields=['coin_id', 'price_usd', 'last_updated_at', 'loaded_at']
    )

with DAG(
    dag_id='crypto_etl_pipeline',
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval='@hourly',
    catchup=False
) as dag:

    create_schema_task = PostgresOperator(
        task_id='create_schema',
        postgres_conn_id='postgres_warehouse',
        sql="CREATE SCHEMA IF NOT EXISTS raw;"
    )

    create_table_task = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres_warehouse',
        sql="""
            CREATE TABLE IF NOT EXISTS raw.crypto_prices (
                id SERIAL PRIMARY KEY,
                coin_id VARCHAR(50),
                price_usd DECIMAL(18, 2),
                last_updated_at TIMESTAMP,
                loaded_at TIMESTAMP
            );
        """
    )

    extract_task = PythonOperator(
        task_id='extract_data',
        python_callable=extract_data
    )

    load_task = PythonOperator(
        task_id='load_data',
        python_callable=load_data
    )

    dbt_run_task = BashOperator(
        task_id='dbt_transform',
        bash_command='cd /opt/airflow/dbt_project && dbt run --profiles-dir .'
    )

    create_schema_task >> create_table_task >> extract_task >> load_task >> dbt_run_task
