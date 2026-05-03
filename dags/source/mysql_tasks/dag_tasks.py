from airflow.providers.postgres.hooks.postgres import PostgresHook
import sys
import os
from get_env import get_env
from schema import table_schema
from source.mysql_tasks.task_items import target_table_max_update_at,extract_mysql_to_redshift,check_current_record_number,extract_mysql_to_redshift_truncate
from airflow.exceptions import AirflowFailException
from datetime import datetime


def check_and_create_redshift_table (target_table, env, source_table) :
    environment = get_env(env)
    conn = environment["REDSHIFT_ANALYTICS_CONNECTION_ID"]
    hook = PostgresHook(postgres_conn_id=conn)
    sql = f"""
    SELECT EXISTS (
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = '{environment["REDSHIFT_ANALYTICS_SCHEMA"]}'
          AND table_name = '{target_table}'
        );
    """
    result = hook.get_first(sql)
    
    if result[0]:
        print(f"table {target_table} already exists")
    else:
        db_source = environment["MYSQL_DATABASE"]
        schema = table_schema(db_source, source_table, env)
        columns  = ",".join([f"{col['name']} {col['type']}" for col in schema])
        sql = f"""
        CREATE TABLE IF NOT EXISTS {environment["REDSHIFT_ANALYTICS_SCHEMA"]}.{target_table} (
        {columns}
        );
        """
        hook.run(sql)
    return "Finish Table Creation Task" 

def extract_mysql_load_redshift (source_table, target_table, timestamp_column, id_columns, env, **kwargs):
    # check for parameters
    dag_run_conf = kwargs.get('dag_run').conf if kwargs.get('dag_run') else {}
    start_time_param = dag_run_conf.get('start_time', None)
    end_time_param = dag_run_conf.get('end_time', None)
    # check target watermark
    max_timestamp = target_table_max_update_at(target_table, timestamp_column, env) 

    if start_time_param and end_time_param :
        start_time = datetime.strptime(start_time_param,"%Y-%m-%d %H:%M:%S")
        end_time = datetime.strptime(end_time_param,"%Y-%m-%d %H:%M:%S")
        if end_time < start_time :
            raise AirflowFailException("Parameter invalid : Start Time > End Time")    
    else :
        start_time = max_timestamp
        end_time = datetime.now().replace(hour=23, minute=59, second=59, microsecond=0)
        
    print(f"Extract and load data with time range {start_time} to {end_time}..")

    extract_mysql_to_redshift(source_table,target_table,start_time,end_time,timestamp_column,id_columns,env)


def extract_mysql_load_redshift_truncate (source_table, target_table, id_columns, env, **kwargs):
    # check current records 
    check_current_record_number (target_table, env)
    
    # extract load with truncate
    extract_mysql_to_redshift_truncate (source_table, target_table,  id_columns, env)



     
