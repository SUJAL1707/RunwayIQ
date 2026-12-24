#!/usr/bin/env bash
# Start Airflow (scheduler + API server/UI + DAG processor + triggerer) in the background.
# UI: http://localhost:8080   Log: airflow_home/standalone.log   Stop: scripts/airflow_stop.sh
set -euo pipefail
source "$(dirname "$0")/airflow_env.sh"
PID_FILE="$AIRFLOW_HOME/standalone.pid"
mkdir -p "$AIRFLOW_HOME"

if [[ -f "$PID_FILE" ]] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
  echo "Airflow already running (pid $(cat "$PID_FILE")). UI: http://localhost:8080"
  exit 0
fi

# Prepare the metadata DB and the 1-slot pools the DAG relies on (idempotent).
airflow db migrate > "$AIRFLOW_HOME/migrate.log" 2>&1
airflow pools set opensky_api 1 "Serialise OpenSky API calls (credit budget)" > /dev/null
airflow pools set duckdb_writer 1 "DuckDB allows a single writer process" > /dev/null

# caffeinate -i keeps the Mac from IDLE-sleeping while Airflow runs (it cannot prevent
# lid-closed sleep). Sleeping mid-task expires Airflow's task tokens and orphans processes.
nohup caffeinate -i airflow standalone > "$AIRFLOW_HOME/standalone.log" 2>&1 &
echo $! > "$PID_FILE"
echo "Airflow starting (pid $!). First start takes ~1 min."
echo "UI:       http://localhost:8080"
echo "Login:    user 'admin', password in $AIRFLOW_HOME/simple_auth_manager_passwords.json.generated"
echo "Log:      tail -f $AIRFLOW_HOME/standalone.log"
