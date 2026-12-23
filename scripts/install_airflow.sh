#!/usr/bin/env bash
# Install Apache Airflow into its own venv (.venv-airflow) using the official constraints
# file. Separate from .venv because Airflow's constraints pin pathspec==1.1.1 while
# dbt-core 1.12 requires pathspec<1.1 – they cannot be installed together.
set -euo pipefail
cd "$(dirname "$0")/.."
AIRFLOW_VERSION=3.4.1
PYTHON_VERSION=3.12
CONSTRAINTS="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

/opt/homebrew/bin/python${PYTHON_VERSION} -m venv .venv-airflow
.venv-airflow/bin/pip install --upgrade pip
.venv-airflow/bin/pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINTS}"
.venv-airflow/bin/pip check
echo "Done. Next: scripts/airflow_start.sh"
