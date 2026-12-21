import subprocess
import sys
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.sdk import DAG

PROJECT_DIR = "/opt/airflow/project"
DBT_BIN = "/home/airflow/.venv-dbt/bin/dbt"

# Process for this DAG:
# 1. the three extractors pull from Supabase, Google Sheets and S3 in parallel
#    and save a fingerprint of what they pulled
# 2. check_for_new_data compares those fingerprints with the last loaded ones
# 3. new data: upload -> bronze -> dbt -> mark as loaded -> success summary
# 4. nothing new: skip all of that and send a "nothing new" message
# a failure in any task sends a failure alert after the retry also fails


def send_failure_alert(context):
    failed_task = context["task_instance"].task_id
    subprocess.run(
        [sys.executable, f"{PROJECT_DIR}/load/send_summary.py",
         "--status", "failed", "--failed-task", failed_task],
        check=False,
    )


def choose_path():
    # the import is inside the function so Airflow doesn't need S3 access
    # every time it scans this file
    sys.path.insert(0, f"{PROJECT_DIR}/extractors")
    from state import find_changed_sources

    changed_sources = find_changed_sources()
    if changed_sources:
        print(f"new data in: {changed_sources}")
        return "upload_to_volume"
    print("nothing new")
    return "send_nothing_new"


default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": send_failure_alert,
}

with DAG(
    dag_id="cdebite_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
) as dag:
    extract_postgres = BashOperator(
        task_id="extract_postgres",
        bash_command=f"python {PROJECT_DIR}/extractors/postgres.py",
    )
    extract_sheets = BashOperator(
        task_id="extract_sheets",
        bash_command=f"python {PROJECT_DIR}/extractors/google_sheets.py",
    )
    copy_s3_events = BashOperator(
        task_id="copy_s3_events",
        bash_command=f"python {PROJECT_DIR}/extractors/s3_events.py",
    )

    check_for_new_data = BranchPythonOperator(
        task_id="check_for_new_data",
        python_callable=choose_path,
    )

    upload_to_volume = BashOperator(
        task_id="upload_to_volume",
        bash_command=f"python {PROJECT_DIR}/load/upload_to_volume.py",
    )
    load_to_bronze = BashOperator(
        task_id="load_to_bronze",
        bash_command=f"python {PROJECT_DIR}/load/load_to_bronze.py",
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {PROJECT_DIR}/dbt && {DBT_BIN} build --target $ENVIRONMENT",
    )
    mark_as_loaded = BashOperator(
        task_id="mark_as_loaded",
        bash_command=f"python {PROJECT_DIR}/load/mark_as_loaded.py",
    )
    send_summary = BashOperator(
        task_id="send_summary",
        bash_command=f"python {PROJECT_DIR}/load/send_summary.py",
    )

    send_nothing_new = BashOperator(
        task_id="send_nothing_new",
        bash_command=f"python {PROJECT_DIR}/load/send_summary.py --status nothing_new",
    )

    [extract_postgres, extract_sheets, copy_s3_events] >> check_for_new_data
    check_for_new_data >> [upload_to_volume, send_nothing_new]
    upload_to_volume >> load_to_bronze >> dbt_build >> mark_as_loaded >> send_summary
