from datawarehouse.data_utils import get_db_connection, close_db_connection, create_schema, create_table, get_video_ids
from datawarehouse.data_modifications import insert_rows, update_rows, delete_rows
from datawarehouse.data_transformations import transform_data
from datawarehouse.data_loading import load_data

import logging
from airflow.decorators import task

logger = logging.getLogger(__name__)
table = "yt_api"

@task
def staging_table():

    schema = 'staging'
    conn,cur = None, None

    try: 
        conn, cur = get_db_connection()
        YT_data = load_data()
        create_schema(schema)
        create_table(schema)

        table_ids = get_video_ids(cur, schema)

        for row in YT_data:
            if len(table_ids) == 0: 
                insert_rows(conn, cur, schema, row)
            else:
                if row['video_id'] in table_ids:
                    update_rows(conn, cur, schema, row)
                else:
                    insert_rows(conn, cur, schema, row)

        ids_in_json = {row['video_id'] for row in YT_data}
        ids_to_delete = set(table_ids) - ids_in_json

        if ids_to_delete:
            delete_rows(conn, cur, schema, ids_to_delete)
        
        logger.info(f"{schema} Table Updated Successfully")

    except Exception as e:
        logger.error(f"Error in {schema} table update: {e}")
        raise e

    finally:
        if conn and cur:
            close_db_connection(conn, cur)


@task
def core_table():
    schema = 'core'
    conn, cur = None, None

    try: 
        conn, cur = get_db_connection()
        
        create_schema(schema)
        create_table(schema)

        table_ids = get_video_ids(cur, schema)

        current_video_ids = set()

        cur.execute(f"SELECT * FROM staging.{table};")
        rows = cur.fetchall()

        for row in rows:
            current_video_ids.add(row['Video_ID'])

            if len(table_ids) == 0:
                transformed_row = transform_data(row)
                insert_rows(conn, cur, schema, transformed_row)
            else:
                transformed_row = transform_data(row)

                if transformed_row['Video_ID'] in table_ids:
                    update_rows(conn, cur, schema, transformed_row)
                else:
                    insert_rows(conn, cur, schema, transformed_row)
        
        ids_to_delete = set(table_ids) - current_video_ids

        if ids_to_delete:
            delete_rows(conn, cur, schema, ids_to_delete)
        
        logger.info(f"{schema} Table Updated Successfully")

    except Exception as e:
        logger.error(f"Error in {schema} table update: {e}")
        raise e

    finally:
        if conn and cur:
            close_db_connection(conn, cur)