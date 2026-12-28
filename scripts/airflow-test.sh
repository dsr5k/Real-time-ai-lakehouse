#!/bin/bash
set -eu
export RIDES_HOME="$PWD"
export AIRFLOW_HOME="$(mktemp -d)"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/orchestration/airflow"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow db migrate
airflow dags test rides_refresh 2025-02-01
