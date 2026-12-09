from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import RealDictCursor

table = "yt_api"

def get_db_connection():
    pg_hook = PostgresHook(postgres_conn_id="postgres_db_yt_elt", database="elt_db")
    connection = pg_hook.get_conn()
    cursor = connection.cursor(cursor_factory=RealDictCursor)
    return connection, cursor


def close_db_connection(connection, cursor):
    cursor.close()
    connection.close()


def create_schema(schema):
    connection, cursor = get_db_connection()
    schema_sql = f"CREATE SCHEMA IF NOT EXISTS {schema};"
    cursor.execute(schema_sql)
    connection.commit()
    close_db_connection(connection, cursor)


def create_table(schema):
    connection, cursor = get_db_connection()
    
    if schema == "staging":
        table_sql = f"""
        CREATE TABLE IF NOT EXISTS {schema}.{table} (
            "Video_ID" VARCHAR(11) PRIMARY KEY NOT NULL,
            "Video_Title" TEXT NOT NULL,
            "Upload_Date" TIMESTAMP NOT NULL,
            "Duration" VARCHAR(20) NOT NULL,
            "Video_Views" INT,
            "Likes_Count" INT,
            "Comments_Count" INT
        );
        """
    else:
        table_sql = f"""
        CREATE TABLE IF NOT EXISTS {schema}.{table} (
            "Video_ID" VARCHAR(11) PRIMARY KEY NOT NULL,
            "Video_Title" TEXT NOT NULL,
            "Upload_Date" TIMESTAMP NOT NULL,
            "Duration" TIME NOT NULL,
            "Video_Type" VARCHAR(10) NOT NULL,
            "Video_Views" INT,
            "Likes_Count" INT,
            "Comments_Count" INT
        );
        """
    cursor.execute(table_sql)
    connection.commit()
    close_db_connection(connection, cursor)


def get_video_ids(cursor, schema):
    cursor.execute(f"""SELECT "Video_ID" FROM {schema}.{table};""")
    ids = cursor.fetchall()
    video_ids = [row["Video_ID"] for row in ids]
    return video_ids 