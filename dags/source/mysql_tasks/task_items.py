from connection import create_mysql_db_connection
from airflow.providers.postgres.hooks.postgres import PostgresHook
from schema import table_schema
from source.mysql_tasks.merge_sql import generate_merge_and_truncate_sql_and
from get_env import get_env
import os
import csv
import datetime
import logging
from airflow.exceptions import AirflowException
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
logging.getLogger('airflow.providers.common.sql.hooks.sql').setLevel(logging.WARNING)


def target_table_max_update_at (target_table, timestamp_column, env) :
    environment = get_env(env)
    conn_id =  environment["REDSHIFT_ANALYTICS_CONNECTION_ID"]
    redshift_schema = environment["REDSHIFT_ANALYTICS_SCHEMA"]
    hook = PostgresHook(postgres_conn_id=conn_id)
    sql = f"""SELECT MAX({timestamp_column}) FROM {redshift_schema}.{target_table}"""
    result = hook.get_first(sql)
    max_timestamp = result[0]
    if max_timestamp is None :
        print(f"Max update_at is null, table {target_table} is probably empty..")
        max_timestamp = datetime.datetime(1970, 1, 1, 0, 0, 0)
    print(f"Max timestamp is {max_timestamp.strftime("%Y-%m-%d %H:%M:%S")}")
    return max_timestamp

def check_current_record_number (target_table, env) :
    environment = get_env(env)
    conn_id =  environment["REDSHIFT_ANALYTICS_CONNECTION_ID"]
    redshift_schema = environment["REDSHIFT_ANALYTICS_SCHEMA"]
    hook = PostgresHook(postgres_conn_id=conn_id)
    sql = f"""SELECT COUNT(*) FROM {redshift_schema}.{target_table}"""
    result = hook.get_first(sql)
    num_of_records = result[0]
    print(f"There are {num_of_records} records")
    return num_of_records

def extract_mysql_to_redshift (source_table,target_table, start_time, end_time, timestamp_column, id_columns, env) :
    environment = get_env(env)
    
    # for redshift conn
    conn_id =  environment["REDSHIFT_ANALYTICS_CONNECTION_ID"]
    redshift_schema = environment["REDSHIFT_ANALYTICS_SCHEMA"]
    hook = PostgresHook(postgres_conn_id=conn_id)
    
    # for mysql conn
    mysql_db = environment["MYSQL_DATABASE"] 
    mysql_conn_id = environment["MYSQL_RETAIL_CONNECTION_ID"]

    #create staging table
    merge_staging_schema = environment["REDSHIFT_MERGE_STAGING_SCHEMA"]
    merge_staging_table = f"{target_table}_merge_staging"
    db_source = environment["MYSQL_DATABASE"]
    schema_from_source = table_schema(db_source, source_table, env)
    merge_table_columns = ",".join([f"{col['name']} {col['type']}" for col in schema_from_source])
    sql_merge_table = f"""
        CREATE TABLE IF NOT EXISTS {merge_staging_schema}.{merge_staging_table} (
        {merge_table_columns}
        );
        TRUNCATE {merge_staging_schema}.{merge_staging_table};
        """
    try: 
        hook.run(sql_merge_table)
        print(f"Merge staging table for table {target_table} has been created")
    except Exception as e:
        print("error: ",e) 
        raise AirflowException(f"Can not create staging table: {e}") 

    # get data update from mysql
    ordering_ids = ",".join([id for id in id_columns])
    try :
        hook_mysq = MySqlHook(mysql_conn_id=mysql_conn_id)
        conn_mysql = hook_mysq.get_conn()
        cursor = conn_mysql.cursor()
        cursor.execute(f"""SELECT * FROM {mysql_db}.{source_table} 
                WHERE {timestamp_column} between timestamp('{start_time}') and timestamp('{end_time}') 
                ORDER BY {timestamp_column},{ordering_ids} 
                """
                )
        rows = cursor.fetchall()
        columns = [desc[0] for desc in cursor.description]
        cursor.close()
        conn_mysql.close()
        total_rows = len(rows)
        print(f"Total rows to process: {total_rows}")
    except Exception as e:
        print("error: ",e) 
        raise AirflowException(f"Can not get data from source") 

    # Main data processing  
    if total_rows==0 :
        print("No rows to process") 
    else :
        folder = f"/tmp/pipeline_staging_{env}"
        try :
            os.makedirs(folder, exist_ok=True)
            filepath = f"{folder}/{source_table}.csv"
            with open(filepath, 'w', newline='') as f:
                writer = csv.writer(f, quoting=csv.QUOTE_NONNUMERIC)
                writer.writerow(columns)
                writer.writerows(rows)
                print(f"Saved {total_rows} rows to {filepath}")
        except Exception as e:
            print("error: ",e) 
            raise AirflowException(f"Can not create csv file") 

        # upload csvv to s3
        s3_bucket = environment["S3_BUCKET"]
        aws_conn_id = environment["AWS_DEFAULT"]
        try:
            s3_hook = S3Hook(aws_conn_id=aws_conn_id)
            s3_key = f"{env}/{target_table}_to_merge.csv"
            s3_hook.load_file(
                filename=filepath,
                key=s3_key,
                bucket_name=s3_bucket,
                replace=True
            )
            print(f"Uploaded to s3://{s3_bucket}/{s3_key}")
            os.remove(filepath)
            print(f"Local file cleaned up")
        except Exception as e:
            print("error: ", e)
            raise AirflowException(f"Can not upload to S3")    
        
        # copy from s3 to merge table
        try:
            iam_role = environment["IAM_ROLE"]
            copy_sql = f"""
                COPY {merge_staging_schema}.{merge_staging_table}
                FROM 's3://{s3_bucket}/{s3_key}'
                IAM_ROLE '{iam_role}'
                CSV
                IGNOREHEADER 1
                TIMEFORMAT 'auto'
                BLANKSASNULL
                EMPTYASNULL;
            """
            hook.run(copy_sql)
            print(f"COPY completed to {merge_staging_schema}.{merge_staging_table}")
            s3_hook.delete_objects(bucket=s3_bucket,keys=s3_key)         
        except Exception as e:
            print("error: ", e)
            raise AirflowException(f"Can not COPY from S3 to Redshift") 
         
        # Merge staging to target
        try:
            sql_target_columns = f"""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = '{redshift_schema}' 
                AND table_name = '{target_table}'
                ORDER BY ordinal_position
            """
            target_columns = [row[0] for row in hook.get_records(sql_target_columns)]
            
            sql_merge = generate_merge_and_truncate_sql_and(
                target_columns,
                id_columns,
                f"{redshift_schema}.{target_table}",
                f"{merge_staging_schema}.{merge_staging_table}"
            )
            hook.run(sql_merge)
            print(f"Merge completed to {redshift_schema}.{target_table}")
            hook.run(f"TRUNCATE {merge_staging_schema}.{merge_staging_table};")
        except Exception as e:
            print("error: ", e)
            raise AirflowException(f"Can not merge staging to target")
        
        return f"Complete loading {total_rows} rows to {target_table}"

    return f"Loadig data completed"

def extract_mysql_to_redshift_truncate (source_table, target_table,  id_columns, env) :
    environment = get_env(env)

    # for redshift conn
    conn_id =  environment["REDSHIFT_ANALYTICS_CONNECTION_ID"]
    redshift_schema = environment["REDSHIFT_ANALYTICS_SCHEMA"]
    hook = PostgresHook(postgres_conn_id=conn_id)
    
    # for mysql conn
    mysql_db = environment["MYSQL_DATABASE"] 
    mysql_conn_id = environment["MYSQL_RETAIL_CONNECTION_ID"]

    # get data update from mysql
    ordering_ids = ",".join([id for id in id_columns])
    try :
        hook_mysq = MySqlHook(mysql_conn_id=mysql_conn_id)
        conn_mysql = hook_mysq.get_conn()
        cursor = conn_mysql.cursor()
        cursor.execute(f"""SELECT * FROM {mysql_db}.{source_table} 
                ORDER BY {ordering_ids} 
                """
                )
        rows = cursor.fetchall()
        columns = [desc[0] for desc in cursor.description]
        cursor.close()
        conn_mysql.close()
        total_rows = len(rows)
        print(f"Total rows to process: {total_rows}")
    except Exception as e:
        print("error: ",e) 
        raise AirflowException(f"Can not get data from source") 
    
    # Main data processing  
    if total_rows==0 :
        print("No rows to process") 
    else :
        folder = f"/tmp/pipeline_staging_{env}"
        try :
            os.makedirs(folder, exist_ok=True)
            filepath = f"{folder}/{source_table}.csv"
            with open(filepath, 'w', newline='') as f:
                writer = csv.writer(f, quoting=csv.QUOTE_NONNUMERIC)
                writer.writerow(columns)
                writer.writerows(rows)
                print(f"Saved {total_rows} rows to {filepath}")
        except Exception as e:
            print("error: ",e) 
            raise AirflowException(f"Can not create csv file") 

        # upload csvv to s3
        s3_bucket = environment["S3_BUCKET"]
        aws_conn_id = environment["AWS_DEFAULT"]
        try:
            s3_hook = S3Hook(aws_conn_id=aws_conn_id)
            s3_key = f"{env}/{target_table}_to_merge.csv"
            s3_hook.load_file(
                filename=filepath,
                key=s3_key,
                bucket_name=s3_bucket,
                replace=True
            )
            print(f"Uploaded to s3://{s3_bucket}/{s3_key}")
            os.remove(filepath)
            print(f"Local file cleaned up")
        except Exception as e:
            print("error: ", e)
            raise AirflowException(f"Can not upload to S3")            
        # truncate table
        try:
            iam_role = environment["IAM_ROLE"]
            copy_sql = f"""
                TRUNCATE {redshift_schema}.{target_table};
                COPY {redshift_schema}.{target_table}
                FROM 's3://{s3_bucket}/{s3_key}'
                IAM_ROLE '{iam_role}'
                CSV
                IGNOREHEADER 1
                BLANKSASNULL
                EMPTYASNULL;
            """
            hook.run(copy_sql)
            print(f"COPY completed to {redshift_schema}.{target_table}")
            s3_hook.delete_objects(bucket=s3_bucket,keys=s3_key) 
        except Exception as e:
            print("error: ", e)
            raise AirflowException(f"Load Truncate {redshift_schema}.{target_table} error ") 
    return f"Task completed"