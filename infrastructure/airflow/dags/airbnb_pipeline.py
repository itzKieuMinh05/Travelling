"""Manual, bounded batch orchestration without Docker socket access."""
from __future__ import annotations
import json
from datetime import datetime, timedelta
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

DEFAULT = {"owner": "data-team", "retries": 1, "retry_delay": timedelta(minutes=2), "email_on_failure": False}

def runner(endpoint: str, **context):
    request = Request(f"http://pipeline-runner:8090{endpoint}", method="POST")
    try:
        with urlopen(request, timeout=4 * 60 * 60) as response:
            body = json.loads(response.read())
    except HTTPError as error:
        raise RuntimeError(error.read().decode()) from error
    if body.get("returncode") != 0:
        raise RuntimeError(body.get("output_tail", "runner failed"))
    if "snapshot_id" in body:
        context["ti"].xcom_push(key="snapshot_id", value=body["snapshot_id"])

with DAG("airbnb_lakehouse_pipeline", start_date=datetime(2024, 1, 1), schedule=None,
         catchup=False, max_active_runs=1, default_args=DEFAULT, tags=["airbnb", "lakehouse"]) as dag:
    ingest = PythonOperator(task_id="validate_and_ingest_bronze", python_callable=runner, op_kwargs={"endpoint": "/ingest"}, execution_timeout=timedelta(hours=2))
    silver = PythonOperator(task_id="bronze_to_silver", python_callable=runner,
        op_kwargs={"endpoint": "/silver?snapshot_id={{ ti.xcom_pull(task_ids='validate_and_ingest_bronze', key='snapshot_id') }}"},
        execution_timeout=timedelta(hours=4))
    dbt_build = BashOperator(task_id="dbt_build_and_test", bash_command="dbt deps --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt && dbt build --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target dev", execution_timeout=timedelta(hours=2))
    publish = BashOperator(task_id="publish_report", bash_command="echo 'Validated Silver and dbt build completed; publication may proceed.'")
    ingest >> silver >> dbt_build >> publish
