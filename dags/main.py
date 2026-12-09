import pendulum
from airflow import DAG
from datetime import datetime, timedelta
from api.video_stats import get_playlist_id, get_video_ids, extract_video_data, save_to_json
from datawarehouse.dwh import staging_table, core_table

# Define the local timezone
local_tz = pendulum.timezone("Asia/Nicosia")

# Default DAG arguments
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "email": "mavrisalex@gmail.com",
    # "retries": 1,
    # "retry_delay": timedelta(minutes=5),
    "max_active_runs": 1,
    "dagrun_timeout": timedelta(minutes=60),
    "start_date": datetime(2026, 5, 1, tzinfo=local_tz),
    "end_date": datetime(2030, 12, 31, tzinfo=local_tz),
}


#DAG 1
with DAG(
    dag_id = "YouTube_Video_Stats",
    default_args=default_args,
    description="A DAG to extract YouTube video statistics and save them to a JSON file",
    schedule = "0 0 * * *",  # Run daily at midnight
    catchup = False,
) as dag_produce:

    # Define the tasks
    playlist_id = get_playlist_id()
    video_ids = get_video_ids(playlist_id)
    extracted_data = extract_video_data(video_ids)
    save_to_json_task = save_to_json(extracted_data)

    # Define task dependencies
    playlist_id >> video_ids >> extracted_data >> save_to_json_task


#DAG 2
with DAG(
    dag_id = "update_db",
    default_args=default_args,
    description="A DAG to process the extracted YouTube video statistics and update the staging and core tables in the data warehouse",
    schedule = None,
    catchup = False,
) as dag_update:

    # Define the tasks
    update_staging = staging_table()
    update_core = core_table()

    # Define task dependencies
    update_staging >> update_core
