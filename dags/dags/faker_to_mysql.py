from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from datetime import datetime, timedelta
import sys
import os

sys.path.insert(0, '/opt/airflow/dags/current/faker')

from generate_orders import generate_orders

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def run_faker(**context):
    execution_date = context['ds']  # YYYY-MM-DD format

    # Get credentials from Airflow connection
    conn = BaseHook.get_connection('mysql_oltp')

    generate_orders(
        execution_date=execution_date,
        host=conn.host,
        port=conn.port or 3306,
        user=conn.login,
        password=conn.password,
        database=conn.schema,
        num_orders=50
    )

with DAG(
    dag_id='faker_to_mysql',
    default_args=default_args,
    description='Generate fake orders into MySQL daily',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['faker', 'mysql', 'oltp'],
) as dag:

    generate_task = PythonOperator(
        task_id='generate_orders',
        python_callable=run_faker,
        provide_context=True,
    )