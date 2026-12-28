"""Airflow 2.10.5. Worker shares the host checkout, broker and lake paths."""

from datetime import datetime, timezone, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    "rides_refresh",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:
    refresh = BashOperator(
        task_id="refresh",
        bash_command='cd "$RIDES_HOME" && make refresh',
        execution_timeout=timedelta(minutes=20),
    )
    verify = BashOperator(
        task_id="verify",
        bash_command='cd "$RIDES_HOME" && .venv/bin/python -m tests.integration.smoke',
    )
    refresh >> verify
