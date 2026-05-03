from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from airflow.models.param import Param
from datetime import datetime, timedelta
import sys
import mysql.connector

sys.path.insert(0, '/opt/airflow/dags/current/faker')

from generate_orders import generate_orders

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def run_faker(**context):
    # Check for manual backfill parameter
    dag_run_conf = context.get('dag_run').conf or {}
    date_to_backfill = dag_run_conf.get('date_to_backfill', None)

    # Use backfill date if provided, otherwise use execution date
    execution_date = date_to_backfill if date_to_backfill else context['ds']

    # Get credentials from Airflow connection
    conn = BaseHook.get_connection('mysql_oltp')

    # Check if orders already exist for this date
    db_conn = mysql.connector.connect(
        host=conn.host,
        port=conn.port or 3306,
        user=conn.login,
        password=conn.password,
        database=conn.schema
    )
    cursor = db_conn.cursor()
    cursor.execute("""
        SELECT COUNT(*) FROM orders 
        WHERE DATE(order_purchase_timestamp) = %s
    """, (execution_date,))
    existing_orders = cursor.fetchone()[0]
    cursor.close()
    db_conn.close()

    if existing_orders > 0:
        print(f"Orders already exist for {execution_date} ({existing_orders} records). Skipping.")
        return

    print(f"No orders found for {execution_date}. Generating...")

    generate_orders(
        execution_date=execution_date,
        host=conn.host,
        port=conn.port or 3306,
        user=conn.login,
        password=conn.password,
        database=conn.schema
    )

with DAG(
    dag_id='faker_to_mysql',
    default_args=default_args,
    description='Generate fake orders into MySQL daily',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['faker', 'mysql', 'oltp'],
    params={
        'date_to_backfill': Param(
            default=None,
            type=['string', 'null'],
            description='Date to backfill in YYYY-MM-DD format. If orders already exist for this date, generation will be skipped.'
        )
    }
) as dag:

    generate_task = PythonOperator(
        task_id='generate_orders',
        python_callable=run_faker,
        provide_context=True,
    )