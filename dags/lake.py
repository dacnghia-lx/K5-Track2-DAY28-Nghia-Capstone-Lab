import os
from datetime import datetime, timedelta, timezone

import requests
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator


def step(name, run_id, **kwargs):
    response = requests.post(
        "http://pipeline:8000/steps/" + name,
        json={"airflow_run_id": run_id},
        headers={"Authorization": "Bearer " + os.environ["PIPELINE_TOKEN"]},
        timeout=180,
    )
    if response.status_code == 422:
        raise AirflowFailException("Contract failed: " + response.text[:400])
    response.raise_for_status()
    return response.json()["changed"]


def build(name, schedule, stages):
    with DAG(
        name,
        schedule=schedule,
        start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        catchup=False,
        max_active_runs=1,
        default_args={"retries": 2, "retry_delay": timedelta(seconds=10)},
    ) as dag:
        prev = None
        for stage, task in stages:
            operator = PythonOperator if prev else ShortCircuitOperator
            op = operator(task_id=task, python_callable=step, op_kwargs=dict(name=stage))
            if prev:
                prev >> op
            prev = op
    return dag


cdc = build(
    "cdc_lake",
    "* * * * *",
    [
        ("bronze", "cdc_to_bronze"),
        ("silver", "bronze_to_silver"),
        ("contract", "contract_check"),
        ("gold", "silver_to_gold"),
        ("publish", "publish"),
    ],
)
documents = build(
    "document_index",
    "*/10 * * * *",
    [(x, x) for x in ("docs_bronze", "docs_silver", "docs_contract", "docs_embed")],
)
