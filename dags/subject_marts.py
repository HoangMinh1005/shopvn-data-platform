"""Refresh portal subject tables from pinned, reconciled source publications."""

from datetime import timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from airflow.timetables.trigger import CronTriggerTimetable

from shopvn.orchestration.subject_marts import prepare_folder

with DAG(
    dag_id="shopvn_subject_marts",
    description="Refresh portal subject marts; this never certifies new source coverage or freshness",
    schedule=CronTriggerTimetable("30 6 * * *", timezone="Asia/Ho_Chi_Minh", run_immediately=False),
    catchup=False, max_active_runs=1, is_paused_upon_creation=False,
    default_args={"owner": "shopvn-data-team", "retries": 1, "retry_delay": timedelta(minutes=5),
                  "execution_timeout": timedelta(minutes=15)},
    tags=["shopvn", "subject-marts", "portal"],
) as dag:
    prepare = PythonOperator(task_id="prepare", python_callable=prepare_folder)
    refresh = SparkSubmitOperator(
        task_id="reconcile_and_publish", conn_id="spark_local", pool="spark_local", durable=False,
        driver_memory="1g", application="/workspace/scripts/jobs/subject_marts_spark.py",
        application_args=["{{ ti.xcom_pull(task_ids='prepare') }}/attempt-{{ ti.try_number }}", "--publish"],
        conf={"spark.ui.enabled": "false"},
    )
    prepare >> refresh
