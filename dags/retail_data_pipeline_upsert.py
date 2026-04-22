from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import datetime, date, timedelta 
import os
from read_file import read_txt_tuple
from get_env import get_env
from source.mysql_tasks.dag_tasks import check_and_create_redshift_table,extract_mysql_load_redshift
from airflow.models.param import Param

active_env = 'prod'
environment = get_env(active_env)
filepath = os.path.join(os.path.dirname(__file__), 'tables', 'retail_tables.txt')
table_list = read_txt_tuple(filepath)

default_dag = {
    "owner": "Boylan Pardosi",
    "start_date" : days_ago(1),
    "email": ["edbottest4@gmail.com"],
    "email_on_failure": True,
    "email_on_entry": True,
    "retries":1,
    "retry_delay": timedelta(minutes=1),
}

def create_dag(dag, source_table, target_table, timestamp_column, env, id_columns) :
    mysql_conn_id = environment["MYSQL_RETAIL_CONNECTION_ID"]
    redshift_conn_id = environment["REDSHIFT_ANALYTICS_CONNECTION_ID"]
    redshift_schema = environment["REDSHIFT_ANALYTICS_SCHEMA"]

    with dag : 
        create_table = PythonOperator (
            task_id = f"create_table_{target_table}",
            python_callable = check_and_create_redshift_table,
            op_kwargs= {"target_table" : target_table, "source_table" : source_table , "env": env}
            )

        extract_and_load = PythonOperator (
            task_id = f"extract_and_load_{target_table}",
            python_callable = extract_mysql_load_redshift,
            op_kwargs= {"target_table" : target_table, "source_table" : source_table , "timestamp_column" : timestamp_column,
                        "id_columns": id_columns, "env": env}
            )


        # TODO: complete task

        create_table >> extract_and_load 
       
schedule = '0 1 * * *'

for table in table_list :
    source_table = table[0]
    target_table = f"{table[0]}_raw"
    timestamp_column = table[1]
    id_columns = table[2]
    env = active_env
    dag_id = f"retail_data_pipeline_table_{source_table}"
    dag = DAG(dag_id,
        params = {
            "start_time": Param(None, type="string", format = "date-time"),
            "end_time": Param(None, type="string", format = "date-time")
        },      
        default_args = default_dag,
        schedule_interval = schedule,
        description = f"Pipeline data from mysql {source_table} to redshift {target_table}", 
        max_active_runs = 1
    )
    
    globals()[dag_id] = (create_dag(dag, source_table,target_table, timestamp_column, env, id_columns)) 

