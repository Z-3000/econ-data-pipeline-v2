from __future__ import annotations

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago


BASE_CMD = 'cd "${ECON_V2_ROOT:-/opt/econ-data-pipeline-v2}" && PYTHONPATH=src python -m econ_v2.cli'


with DAG(
    dag_id="econ_v2_dq_report",
    start_date=days_ago(1),
    schedule_interval="0 9 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["econ-v2", "dq"],
) as dag:
    start = EmptyOperator(task_id="start")
    validate_stock_daily_bars = BashOperator(
        task_id="validate_stock_daily_bars",
        bash_command=f"{BASE_CMD} validate-stock --coverage-mode present",
    )
    validate_economy_indicators = BashOperator(
        task_id="validate_economy_indicators",
        bash_command=f"{BASE_CMD} validate-economy --coverage-mode present",
    )
    write_dq_report = BashOperator(
        task_id="write_dq_report",
        bash_command=f"{BASE_CMD} dq-report --report-type daily",
    )
    end = EmptyOperator(task_id="end")

    start >> [validate_stock_daily_bars, validate_economy_indicators] >> write_dq_report >> end

