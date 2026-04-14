from __future__ import annotations

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
import pendulum


BASE_CMD = 'cd "${ECON_V2_ROOT:-/opt/econ-data-pipeline-v2}" && PYTHONPATH=src python -m econ_v2.cli'
LIVE_BUCKET = "{{ var.value.get('ECON_V2_LIVE_BUCKET', 'econ_market_v2_live') }}"
RUN_ID = "{{ dag.dag_id }}/{{ ts_nodash }}"
RAW_NEWS = f"data/raw/news/{RUN_ID}"
LOCAL_TZ = pendulum.timezone("Asia/Seoul")


with DAG(
    dag_id="econ_v2_news_daily",
    start_date=pendulum.datetime(2026, 4, 14, 18, tz=LOCAL_TZ),
    schedule_interval="0 18 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["econ-v2", "news"],
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    create_or_check_live_bucket = BashOperator(
        task_id="create_or_check_live_bucket",
        bash_command=f'{BASE_CMD} create-bucket --bucket "{LIVE_BUCKET}"',
    )
    collect_naver_news = BashOperator(
        task_id="collect_naver_news",
        bash_command=f'{BASE_CMD} collect-news --raw-dir "{RAW_NEWS}"',
    )
    normalize_news_articles = BashOperator(
        task_id="normalize_news_articles",
        bash_command=f'{BASE_CMD} normalize-news --raw-dir "{RAW_NEWS}"',
    )
    validate_news_articles = BashOperator(
        task_id="validate_news_articles",
        bash_command=f"{BASE_CMD} validate-news --coverage-mode present",
    )
    load_news_to_influx_v2 = BashOperator(
        task_id="load_news_to_influx_v2",
        bash_command=f'{BASE_CMD} load-news --bucket "{LIVE_BUCKET}"',
    )
    write_daily_dq_report = BashOperator(
        task_id="write_daily_dq_report",
        bash_command=f"{BASE_CMD} dq-report --report-type daily",
    )

    start >> create_or_check_live_bucket >> collect_naver_news
    collect_naver_news >> normalize_news_articles >> validate_news_articles
    validate_news_articles >> load_news_to_influx_v2 >> write_daily_dq_report >> end
