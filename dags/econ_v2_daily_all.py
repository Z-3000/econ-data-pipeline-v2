from __future__ import annotations

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
import pendulum


BASE_CMD = 'cd "${ECON_V2_ROOT:-/opt/econ-data-pipeline-v2}" && PYTHONPATH=src python -m econ_v2.cli'
LIVE_BUCKET = "{{ var.value.get('ECON_V2_LIVE_BUCKET', 'econ_market_v2_live') }}"
START_DATE = "{{ macros.ds_add(ds, -10) }}"
END_DATE = "{{ macros.ds_add(ds, 1) }}"
RUN_ID = "{{ dag.dag_id }}/{{ ts_nodash }}"
RAW_STOCK = f"data/raw/stock/{RUN_ID}"
RAW_ECONOMY = f"data/raw/economy/{RUN_ID}"
RAW_NEWS = f"data/raw/news/{RUN_ID}"
LOCAL_TZ = pendulum.timezone("Asia/Seoul")


with DAG(
    dag_id="econ_v2_daily_all",
    start_date=pendulum.datetime(2026, 4, 14, tz=LOCAL_TZ),
    schedule_interval="0 8,16 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["econ-v2", "daily"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    determine_target_dates = BashOperator(
        task_id="determine_target_dates",
        bash_command=f'echo "daily range: {START_DATE} to {END_DATE}"',
    )
    create_or_check_live_bucket = BashOperator(
        task_id="create_or_check_live_bucket",
        bash_command=f'{BASE_CMD} create-bucket --bucket "{LIVE_BUCKET}"',
    )
    collect_kr_daily_bars = BashOperator(
        task_id="collect_kr_daily_bars",
        bash_command=f'{BASE_CMD} collect-stock --market KR --start "{START_DATE}" --end "{END_DATE}" --raw-dir "{RAW_STOCK}"',
    )
    collect_us_daily_bars = BashOperator(
        task_id="collect_us_daily_bars",
        bash_command=f'{BASE_CMD} collect-stock --market US --start "{START_DATE}" --end "{END_DATE}" --raw-dir "{RAW_STOCK}"',
    )
    collect_latest_economy = BashOperator(
        task_id="collect_latest_economy",
        bash_command=f'{BASE_CMD} collect-fred --start "{START_DATE}" --end "{END_DATE}" --raw-dir "{RAW_ECONOMY}" && {BASE_CMD} collect-ecos --start "{START_DATE}" --end "{END_DATE}" --raw-dir "{RAW_ECONOMY}" && {BASE_CMD} collect-commodities --start "{START_DATE}" --end "{END_DATE}" --raw-dir "{RAW_ECONOMY}"',
    )
    collect_latest_news = BashOperator(
        task_id="collect_latest_news",
        bash_command=f'{BASE_CMD} collect-news --raw-dir "{RAW_NEWS}"',
    )
    normalize_daily_outputs = BashOperator(
        task_id="normalize_daily_outputs",
        bash_command=f'{BASE_CMD} normalize-stock --raw-dir "{RAW_STOCK}" && {BASE_CMD} normalize-economy --raw-dir "{RAW_ECONOMY}" && {BASE_CMD} normalize-news --raw-dir "{RAW_NEWS}"',
    )
    validate_daily_outputs = BashOperator(
        task_id="validate_daily_outputs",
        bash_command=f"{BASE_CMD} validate-stock --coverage-mode present && {BASE_CMD} validate-economy --coverage-mode present && {BASE_CMD} validate-news --coverage-mode present",
    )
    load_daily_to_influx_v2 = BashOperator(
        task_id="load_daily_to_influx_v2",
        bash_command=f'{BASE_CMD} load-stock --bucket "{LIVE_BUCKET}" && {BASE_CMD} load-economy --bucket "{LIVE_BUCKET}" && {BASE_CMD} load-news --bucket "{LIVE_BUCKET}"',
    )
    validate_daily_csv_vs_influx = BashOperator(
        task_id="validate_daily_csv_vs_influx",
        bash_command=f'{BASE_CMD} validate-csv-vs-influx --bucket "{LIVE_BUCKET}" --dataset all',
    )
    write_daily_dq_report = BashOperator(
        task_id="write_daily_dq_report",
        bash_command=f"{BASE_CMD} dq-report --report-type daily",
    )
    notify = BashOperator(
        task_id="notify",
        bash_command='echo "econ_v2_daily_all complete"',
    )

    start >> determine_target_dates >> create_or_check_live_bucket
    create_or_check_live_bucket >> [collect_kr_daily_bars, collect_us_daily_bars, collect_latest_economy, collect_latest_news]
    [collect_kr_daily_bars, collect_us_daily_bars, collect_latest_economy, collect_latest_news] >> normalize_daily_outputs
    normalize_daily_outputs >> validate_daily_outputs >> load_daily_to_influx_v2
    load_daily_to_influx_v2 >> validate_daily_csv_vs_influx >> write_daily_dq_report >> notify >> end
