from connection import create_mysql_db_connection
from airflow.providers.postgres.hooks.postgres import PostgresHook
from schema import table_schema
from source.mysql_tasks.merge_sql import generate_merge_and_truncate_sql_and
from get_env import get_env
import os
import csv
import datetime
import logging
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

def extract_mysql_to_redshift (source_table,target_table, start_time, end_time, timestamp_column, id_columns, env) :
    environment = get_env(env)
    
    conn_id =  environment["REDSHIFT_ANALYTICS_CONNECTION_ID"]
    redshift_schema = environment["REDSHIFT_ANALYTICS_SCHEMA"]
    hook = PostgresHook(postgres_conn_id=conn_id)
    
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
    hook.run(sql_merge_table)
    print(f"Merge staging table for table {target_table} has been created")

    # extract from source and load to merge table
    mysql_db = environment["MYSQL_DATABASE"] 
    mydb, mycursor = create_mysql_db_connection(env)
    sql_extract_data = f"""SELECT * FROM {mysql_db}.{source_table} 
        WHERE {timestamp_column} between timestamp('{start_time}') and timestamp('{end_time}') 
        ORDER BY {timestamp_column} """
    mycursor.execute(sql_extract_data)

    batch_size = 500
    batch_number = 1
    while True:
        print(f"Load batch {batch_number} with batch size {batch_size} to merging table")
        rows = mycursor.fetchmany(batch_size)
        if not rows:
            break
        columns = [desc[0] for desc in mycursor.description]
        rows_as_tuples = [tuple(row[col] for col in columns) for row in rows]
        
        # Use execute_values for bulk insert instead of insert_rows
        conn = hook.get_conn()
        cur = conn.cursor()
        
        placeholders = ','.join(['%s'] * len(columns))
        insert_sql = f"INSERT INTO {merge_staging_schema}.{merge_staging_table} ({','.join(columns)}) VALUES ({placeholders})"
        
        cur.executemany(insert_sql, rows_as_tuples)
        conn.commit()
        cur.close()
        
        print(f"Batch {batch_number} inserted {len(rows_as_tuples)} rows")
        
        """"
        columns = [desc[0] for desc in mycursor.description]
        rows_as_tuples = [tuple(row[col] for col in columns) for row in rows]
        hook.insert_rows(
            table = f"{merge_staging_schema}.{merge_staging_table}",
            rows = rows_as_tuples ,
            target_fields = [desc[0] for desc in mycursor.description],
            commit_every=1000
        )
        """
        batch_number += 1
    print(f"Completed loading {batch_number-1}")
    mycursor.close()
    mydb.close()

    # merge staging table to target table

    sql_target_columns = f"""
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = '{redshift_schema}' AND table_name = '{target_table}'
            ORDER BY ordinal_position;
            """
    target_columns = [row[0] for row in hook.get_records(sql_target_columns)]
    sql_merge = generate_merge_and_truncate_sql_and(target_columns,id_columns,f"{redshift_schema}.{target_table}",f"{merge_staging_schema}.{merge_staging_table}")
    hook.run(sql_merge)
    print(f"Complete loading data to {target_table}")
    return f"Complete loading data to {target_table}"
    