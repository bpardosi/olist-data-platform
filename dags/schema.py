from connection import create_mysql_db_connection

def table_schema(db, table, env) :
    mydb, mycursor = create_mysql_db_connection(env)
    query = f"DESCRIBE {db}.{table};"
    mycursor.execute(query)
    myresult = mycursor.fetchall()
    mycursor.close()
    mydb.close()

    redshift_type_mapping = {
    'int': 'INTEGER',
    'tinyint': 'SMALLINT',
    'bigint': 'BIGINT',
    'varchar': 'VARCHAR',
    'float': 'REAL',
    'datetime': 'TIMESTAMP',
    'text': 'VARCHAR(MAX)',
    'timestamp': 'TIMESTAMP',
    'double': 'DOUBLE PRECISION',
    'longtext': 'VARCHAR(MAX)',
    'date': 'DATE',
    'tinytext': 'VARCHAR(255)',
    'bigint unsigned': 'BIGINT',
    'int unsigned': 'INTEGER',
    'enum': 'VARCHAR(255)',
    'longblob': 'VARBYTE',
    'blob': 'VARBYTE',
    'mediumtext': 'VARCHAR(MAX)',
    'decimal': 'DECIMAL(18,2)',
    'numeric': 'DECIMAL(18,2)',
    # Add more mappings as needed
    }

    schema = []

    for column in myresult :
        schema.append(
            {"name": column['Field'],
            "type": redshift_type_mapping[column["Type"].split('(')[0]]}
            )
    
    return schema