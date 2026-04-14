from __future__ import annotations

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago


BASE_CMD = 'cd "${ECON_V2_ROOT:-/opt/econ-data-pipeline-v2}" && PYTHONPATH=src python -m econ_v2.cli'
START_DATE = "{{ var.value.get('ECON_V2_START_DATE', '2010-01-01') }}"
END_DATE = "{{ ds }}"
BACKFILL_BUCKET = "{{ var.value.get('ECON_V2_BACKFILL_BUCKET', 'econ_market_v2_backfill') }}"
RUN_ID = "{{ dag.dag_id }}/{{ ts_nodash }}"
RAW_STOCK = f"data/raw/stock/{RUN_ID}"
RAW_ECONOMY = f"data/raw/economy/{RUN_ID}"


with DAG(
    dag_id="econ_v2_backfill_all",
    start_date=days_ago(1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["econ-v2", "backfill"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    create_or_check_v2_bucket = BashOperator(
        task_id="create_or_check_v2_bucket",
        bash_command=f'{BASE_CMD} create-bucket --bucket "{BACKFILL_BUCKET}"',
    )
    load_universe_configs = BashOperator(
        task_id="load_universe_configs",
        bash_command=f"{BASE_CMD} validate-config",
    )

    extract_stock_kr_2010_current = BashOperator(
        task_id="extract_stock_kr_2010_current",
        bash_command=f'{BASE_CMD} collect-stock --market KR --start "{START_DATE}" --end "{END_DATE}" --raw-dir "{RAW_STOCK}"',
    )
    extract_stock_us_2010_current = BashOperator(
        task_id="extract_stock_us_2010_current",
        bash_command=f'{BASE_CMD} collect-stock --market US --start "{START_DATE}" --end "{END_DATE}" --raw-dir "{RAW_STOCK}"',
    )
    normalize_stock_daily_bars = BashOperator(
        task_id="normalize_stock_daily_bars",
        bash_command=f'{BASE_CMD} normalize-stock --raw-dir "{RAW_STOCK}"',
    )
    validate_stock_daily_bars = BashOperator(
        task_id="validate_stock_daily_bars",
        bash_command=f"{BASE_CMD} validate-stock",
    )
    load_stock_to_influx_v2 = BashOperator(
        task_id="load_stock_to_influx_v2",
        bash_command=f'{BASE_CMD} load-stock --bucket "{BACKFILL_BUCKET}"',
    )

    extract_fred_2010_current = BashOperator(
        task_id="extract_fred_2010_current",
        bash_command=f'{BASE_CMD} collect-fred --start "{START_DATE}" --end "{END_DATE}" --raw-dir "{RAW_ECONOMY}"',
    )
    extract_ecos_2010_current = BashOperator(
        task_id="extract_ecos_2010_current",
        bash_command=f'{BASE_CMD} collect-ecos --start "{START_DATE}" --end "{END_DATE}" --raw-dir "{RAW_ECONOMY}"',
    )
    extract_commodity_2010_current = BashOperator(
        task_id="extract_commodity_2010_current",
        bash_command=f'{BASE_CMD} collect-commodities --start "{START_DATE}" --end "{END_DATE}" --raw-dir "{RAW_ECONOMY}"',
    )
    normalize_economy_indicators = BashOperator(
        task_id="normalize_economy_indicators",
        bash_command=f'{BASE_CMD} normalize-economy --raw-dir "{RAW_ECONOMY}"',
    )
    validate_economy_indicators = BashOperator(
        task_id="validate_economy_indicators",
        bash_command=f"{BASE_CMD} validate-economy",
    )
    load_economy_to_influx_v2 = BashOperator(
        task_id="load_economy_to_influx_v2",
        bash_command=f'{BASE_CMD} load-economy --bucket "{BACKFILL_BUCKET}"',
    )

    validate_csv_vs_influx_v2 = BashOperator(
        task_id="validate_csv_vs_influx_v2",
        bash_command=f'{BASE_CMD} validate-csv-vs-influx --bucket "{BACKFILL_BUCKET}" --dataset all',
    )
    write_backfill_report = BashOperator(
        task_id="write_backfill_report",
        bash_command=f"{BASE_CMD} dq-report --report-type backfill",
    )

    start >> create_or_check_v2_bucket >> load_universe_configs
    load_universe_configs >> [extract_stock_kr_2010_current, extract_stock_us_2010_current]
    [extract_stock_kr_2010_current, extract_stock_us_2010_current] >> normalize_stock_daily_bars
    normalize_stock_daily_bars >> validate_stock_daily_bars >> load_stock_to_influx_v2

    load_universe_configs >> [extract_fred_2010_current, extract_ecos_2010_current, extract_commodity_2010_current]
    [extract_fred_2010_current, extract_ecos_2010_current, extract_commodity_2010_current] >> normalize_economy_indicators
    normalize_economy_indicators >> validate_economy_indicators >> load_economy_to_influx_v2

    [load_stock_to_influx_v2, load_economy_to_influx_v2] >> validate_csv_vs_influx_v2
    validate_csv_vs_influx_v2 >> write_backfill_report >> end

