"""Airflow orchestration for the on-prem AdventureWorks Iceberg POC."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from lakehouse.ingestion import ingest_to_hdfs, validate_raw_batch
from lakehouse.publish import publish_batch

LOG = logging.getLogger(__name__)


def failure_injection(**context) -> None:
    """Optional, visible failure point used only for the recovery demonstration."""
    dag_run = context.get("dag_run")
    conf = (dag_run.conf or {}) if dag_run else {}
    if conf.get("simulate_failure", False):
        LOG.error("Intentional failure requested via dag_run.conf.simulate_failure")
        raise RuntimeError("DEMO_FAILURE: intentional failure after quality_check")
    LOG.info("Failure injection disabled; proceeding to Gold publication")


with DAG(
    dag_id="adventureworks_onprem_lakehouse",
    description="AdventureWorks ingest → validate → Bronze → Silver → DQ → Gold → publish",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=5),
    },
    tags=["adventureworks", "spark", "iceberg", "jdbc-catalog", "hdfs", "on-prem", "poc"],
) as dag:
    batch_id = "{{ dag_run.conf.get('batch_id', 'demo_batch') if dag_run else 'demo_batch' }}"

    ingest = PythonOperator(
        task_id="ingest",
        python_callable=ingest_to_hdfs,
        op_kwargs={"batch_id": batch_id},
        execution_timeout=timedelta(minutes=20),
    )

    validate = PythonOperator(
        task_id="validate",
        python_callable=validate_raw_batch,
        op_kwargs={"batch_id": batch_id},
        execution_timeout=timedelta(minutes=5),
    )

    bronze = BashOperator(
        task_id="bronze",
        bash_command='/opt/airflow/app/scripts/spark_submit.sh bronze --batch-id "$BATCH_ID"',
        env={"BATCH_ID": "{{ ti.xcom_pull(task_ids='ingest')['batch_id'] }}"},
        append_env=True,
        execution_timeout=timedelta(hours=1),
    )

    silver = BashOperator(
        task_id="silver",
        bash_command='/opt/airflow/app/scripts/spark_submit.sh silver --batch-id "$BATCH_ID"',
        env={"BATCH_ID": "{{ ti.xcom_pull(task_ids='ingest')['batch_id'] }}"},
        append_env=True,
        execution_timeout=timedelta(hours=1),
    )

    quality_check = BashOperator(
        task_id="quality_check",
        bash_command='/opt/airflow/app/scripts/spark_submit.sh quality_check --batch-id "$BATCH_ID"',
        env={"BATCH_ID": "{{ ti.xcom_pull(task_ids='ingest')['batch_id'] }}"},
        append_env=True,
        execution_timeout=timedelta(minutes=30),
    )

    fail_demo = PythonOperator(
        task_id="failure_injection",
        python_callable=failure_injection,
        retries=0,
        execution_timeout=timedelta(minutes=2),
    )

    gold = BashOperator(
        task_id="gold",
        bash_command='/opt/airflow/app/scripts/spark_submit.sh gold --batch-id "$BATCH_ID"',
        env={"BATCH_ID": "{{ ti.xcom_pull(task_ids='ingest')['batch_id'] }}"},
        append_env=True,
        execution_timeout=timedelta(minutes=45),
    )

    publish = PythonOperator(
        task_id="publish",
        python_callable=publish_batch,
        op_kwargs={"batch_id": batch_id},
        retries=2,
        execution_timeout=timedelta(minutes=10),
    )

    ingest >> validate >> bronze >> silver >> quality_check >> fail_demo >> gold >> publish
