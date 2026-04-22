def generate_merge_and_truncate_sql_and(columns, id_columns, target_table, staging_table):

    # ON condition
    on_clause = " AND ".join(
        [f"t.{col} = s.{col}" for col in id_columns]
    )

    # columns to update (exclude keys)
    update_columns = [col for col in columns if col not in id_columns]

    update_clause = ",\n        ".join(
        [f"{col} = s.{col}" for col in update_columns]
    )

    insert_columns = ",\n        ".join(columns)
    insert_values = ",\n        ".join([f"s.{col}" for col in columns])

    sql = f"""
    MERGE INTO {target_table} AS t
    USING {staging_table} AS s
    ON {on_clause}

    WHEN MATCHED AND t.updated_at < s.updated_at THEN
        UPDATE SET
            {update_clause}

    WHEN NOT MATCHED THEN
        INSERT (
            {insert_columns}
        )
        VALUES (
            {insert_values}
        );
    
    TRUNCATE {staging_table}; 
    """

    return sql