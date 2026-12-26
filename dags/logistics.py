"""One date cohort per scheduled run, bounded explicit date range for manual refresh."""

from datetime import timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, DeadlineAlert, DeadlineReference, Param, SyncCallback
from airflow.timetables.trigger import CronTriggerTimetable

from shopvn.orchestration.callbacks import deadline_exceeded
from shopvn.orchestration.logistics import extract, fail, verify

with DAG(
    dag_id="shopvn_logistics_operations",
    schedule=CronTriggerTimetable("0 5 * * *", timezone="Asia/Ho_Chi_Minh", run_immediately=False),
    catchup=False, max_active_runs=1, is_paused_upon_creation=True,
    params={"start_date": Param("", type="string"), "end_date": Param("", type="string"),
            "max_orders": Param(25_000, type="integer", minimum=1, maximum=25_000),
            "force_validation_failure": Param(False, type="boolean")},
    default_args={"retries": 1, "retry_delay": timedelta(seconds=20),
                  "execution_timeout": timedelta(minutes=15), "on_failure_callback": fail},
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(minutes=30),
        callback=SyncCallback(deadline_exceeded),
    ),
    tags=["shopvn", "logistics", "operations"],
) as dag:
    capture_task = PythonOperator(task_id="capture", python_callable=extract)
    publish = SparkSubmitOperator(
        task_id="validate_and_publish", conn_id="spark_local", pool="spark_local", durable=False,
        driver_memory="1g", application="/workspace/scripts/jobs/logistics_spark.py",
        application_args=["{{ ti.xcom_pull(task_ids='capture') }}", "--publish",
                          "--failure-mode", "{{ 'force' if params.force_validation_failure else 'normal' }}"],
        conf={"spark.ui.enabled": "false"},
    )
    check = PythonOperator(task_id="verify_publication", python_callable=verify)
    capture_task >> publish >> check
