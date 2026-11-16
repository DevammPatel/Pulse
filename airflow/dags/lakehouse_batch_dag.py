"""
The batch side of the lakehouse.

Every 15 minutes (BATCH_SCHEDULE):
  1. quality_gate  Great Expectations checks on the recent silver ticks.
                   If one fails, nothing below runs.
  2. dbt_run       builds the staging views and the marts.
  3. dbt_test      tests what was built.

The Spark streaming job runs on its own, outside Airflow. It also compacts
and trims its own tables, because Delta on S3 is only safe with one writer
per table (see streaming/jobs/maintenance.py).

dbt and Great Expectations are installed in their own virtualenvs in the
image, so the tasks call them as commands rather than importing them.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DBT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/pulse/dbt")
QUALITY_PYTHON = os.getenv("QUALITY_PYTHON", "/opt/quality-venv/bin/python")
QUALITY_SCRIPT = "/opt/pulse/quality/run_checkpoint.py"

with DAG(
    dag_id="lakehouse_batch",
    description="Quality gate, then dbt marts and tests, over the streaming tables",
    default_args={
        "owner": "pulse",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    start_date=datetime(2024, 1, 1),
    schedule=os.getenv("BATCH_SCHEDULE", "*/15 * * * *"),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "dbt", "quality"],
) as dag:

    quality_gate = BashOperator(
        task_id="quality_gate",
        bash_command=f"{QUALITY_PYTHON} {QUALITY_SCRIPT}",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_DIR} && dbt run",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && dbt test",
    )

    quality_gate >> dbt_run >> dbt_test
