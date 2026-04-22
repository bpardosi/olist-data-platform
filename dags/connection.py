import mysql.connector
from airflow.hooks.base import BaseHook
from dotenv import load_dotenv
import os


def create_mysql_db_connection (env) :
    load_dotenv(f"/dags/.env.{env}" , verbose=True, override=True)
    conn = BaseHook.get_connection(os.getenv("MYSQL_RETAIL_CONNECTION_ID"))
    
    mydb = mysql.connector.connect(
        host = conn.host,
        user = conn.login,
        password = conn.password,
        port = conn.port,
        database = conn.schema 
        )
    
    mycursor = mydb.cursor(dictionary=True)

    return mydb, mycursor