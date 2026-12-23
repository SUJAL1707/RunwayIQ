# Source this file (don't execute it):  source scripts/airflow_env.sh
# Puts Airflow's state inside the project (gitignored) and activates the Airflow venv.
RUNWAYIQ_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]:-$0}")/.." && pwd)"
export AIRFLOW_HOME="$RUNWAYIQ_ROOT/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="$RUNWAYIQ_ROOT/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DEFAULT_TIMEZONE=utc
# macOS: avoid crashes when Airflow forks processes after Objective-C libs load.
export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES
export NO_PROXY="*"
source "$RUNWAYIQ_ROOT/.venv-airflow/bin/activate"
