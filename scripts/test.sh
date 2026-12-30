#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
AIRFLOW_HOME=$(mktemp -d "$PWD/.airflow-test.XXXXXXXX")
export AIRFLOW_HOME
trap 'rm -rf "$AIRFLOW_HOME"' EXIT
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
export AIRFLOW__CORE__LOAD_EXAMPLES=False AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AWS_EC2_METADATA_DISABLED=true AIRFLOW__CORE__EXECUTOR=SequentialExecutor
.venv/bin/airflow db migrate >/dev/null
.venv/bin/python -m pytest -q "$@"
