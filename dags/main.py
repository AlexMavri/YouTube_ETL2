import pendulum
from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from api.video_stats import get_playlist_id, get_video_ids, extract_video_data, save_to_json
from datawarehouse.dwh import staging_table, core_table
from dataquality.soda import yt_elt_data_quality_check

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

    trigger_update_db = TriggerDagRunOperator(
        task_id="trigger_update_db",
        trigger_dag_id="update_db"
    )

    # Define task dependencies
    playlist_id >> video_ids >> extracted_data >> save_to_json_task >> trigger_update_db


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

    trigger_data_quality = TriggerDagRunOperator(
        task_id="trigger_data_quality",
        trigger_dag_id="Data_Quality_Check"
    )

    # Define task dependencies
    update_staging >> update_core >> trigger_data_quality


#DAG 3
with DAG(
    dag_id = "Data_Quality_Check",
    default_args=default_args,
    description="A DAG to perform data quality checks on the staging and core tables using Soda Core",
    schedule = None,
    catchup = False,
) as dag_data_quality:

    # Define the tasks
    data_quality_task_staging = yt_elt_data_quality_check(schema='staging')
    data_quality_task_core = yt_elt_data_quality_check(schema='core')

    # Define task dependencies
    data_quality_task_staging >> data_quality_task_core 
