"""CryptoPulse Airflow DAG (OPTIONAL).

Airflow is NOT a dependency of CryptoPulse and is NOT needed to run the
pipeline locally — ``python main.py run`` and ``python main.py schedule``
are the supported ways to run it. This DAG exists only for teams that
already run Apache Airflow and want to trigger the same CLI from there.

It runs ``python main.py run --source api`` every 5 minutes via a
BashOperator, matching the built-in scheduler. Install Airflow
separately and point the BashOperator's working directory at a
CryptoPulse checkout (with its virtualenv and DATABASE_URL configured)
before enabling this DAG.
"""

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
except ImportError:  # Airflow not installed — the DAG is optional.
    DAG = None  # type: ignore
    BashOperator = None  # type: ignore

default_args = {
    "owner": "cryptopulse",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# Adjust CRYPTOPULSE_DIR to the checkout path on the Airflow worker.
CRYPTOPULSE_DIR = "/app"

if DAG is not None:
    with DAG(
        dag_id="cryptopulse_5min",
        default_args=default_args,
        description="CryptoPulse live ingestion every 5 minutes: python main.py run --source api",
        schedule_interval=timedelta(minutes=5),
        start_date=datetime(2026, 11, 29),
        catchup=False,
        tags=["cryptopulse", "crypto", "etl"],
    ) as dag:
        run_pipeline = BashOperator(
            task_id="run_cryptopulse",
            bash_command=f"cd {CRYPTOPULSE_DIR} && python main.py run --source api",
        )
