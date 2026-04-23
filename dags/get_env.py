import os
from dotenv import load_dotenv
base_dir = os.path.dirname(os.path.abspath(__file__))

def get_env(env):
    load_dotenv(os.path.join(base_dir, f".env.{env}"), verbose=True, override=True)
    environment = {
        "MYSQL_RETAIL_CONNECTION_ID": os.getenv("MYSQL_RETAIL_CONNECTION_ID"),
        "MYSQL_DATABASE" : os.getenv("MYSQL_DATABASE"),
        "REDSHIFT_ANALYTICS_CONNECTION_ID": os.getenv("REDSHIFT_ANALYTICS_CONNECTION_ID"),
        "REDSHIFT_ANALYTICS_SCHEMA": os.getenv("REDSHIFT_ANALYTICS_SCHEMA"),
        "REDSHIFT_DATABASE": os.getenv("REDSHIFT_DATABASE"),
        "REDSHIFT_MERGE_STAGING_SCHEMA" : os.getenv("REDSHIFT_MERGE_STAGING_SCHEMA"),
        "S3_BUCKET" : os.getenv("S3_BUCKET"),
        "AWS_DEFAULT" : os.getenv("AWS DEFAULT"),
        "IAM_ROLE" : os.getenv("IAM_ROLE")
    }
    return environment
