#!/usr/bin/env bash
# Stop the background Airflow started by scripts/airflow_start.sh (and all its children).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PID_FILE="$ROOT/airflow_home/standalone.pid"

if [[ ! -f "$PID_FILE" ]]; then
  echo "No PID file – Airflow not started by airflow_start.sh?"; exit 0
fi
PID="$(cat "$PID_FILE")"
if kill -0 "$PID" 2>/dev/null; then
  # airflow standalone runs its components as child processes: stop the whole group.
  PGID="$(ps -o pgid= -p "$PID" | tr -d ' ')"
  kill -TERM -- "-$PGID" 2>/dev/null || kill -TERM "$PID"
  for _ in {1..20}; do kill -0 "$PID" 2>/dev/null || break; sleep 1; done
  kill -0 "$PID" 2>/dev/null && { echo "Forcing stop"; kill -KILL -- "-$PGID" 2>/dev/null; }
  echo "Airflow stopped."
else
  echo "Airflow was not running."
fi
rm -f "$PID_FILE"
