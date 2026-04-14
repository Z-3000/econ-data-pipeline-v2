# Airflow Operations

## Runtime

Airflow runs through Docker Compose on the Raspberry Pi. It does not share the v1 project `.venv`.

```bash
cp .env.example .env
mkdir -p logs/airflow
chmod -R a+rwX logs/airflow
docker compose -f docker-compose.airflow.yaml up airflow-init
docker compose -f docker-compose.airflow.yaml up -d airflow-webserver airflow-scheduler
```

Default web login in the sample compose file:

- username: `admin`
- password: `admin`

Change this before any network-exposed operation.

## Variables

Import `config/airflow_variables.example.json` or create:

```text
ECON_V2_START_DATE=2010-01-01
ECON_V2_BACKFILL_BUCKET=econ_market_v2_backfill
ECON_V2_LIVE_BUCKET=econ_market_v2_live
ECON_V2_TIMEZONE=Asia/Seoul
ECON_V2_DQ_STRICT=true
```

## Connections

Create these Airflow Connections before production operation:

```text
influxdb_econ_v2
fred_api
ecos_api
telegram_alert
```

The first implementation reads `INFLUXDB_*`, `FRED_API_KEY`, `ECOS_API_KEY`, `NAVER_CLIENT_ID`, and `NAVER_CLIENT_SECRET` from environment variables for simple local and Docker operation. Mapping those to Airflow Connections is a production hardening task.

## DAGs

- `econ_v2_backfill_all`: 2010-current fresh pull, canonical generation, DQ, InfluxDB load, CSV vs InfluxDB validation
- `econ_v2_daily_all`: rolling daily update into `econ_market_v2_live`, scheduled at `0 8,16 * * *` in `Asia/Seoul`
- `econ_v2_news_daily`: Naver news-only update into `econ_market_v2_live`, scheduled at `0 18 * * *` in `Asia/Seoul`
- `econ_v2_dq_report`: current canonical DQ report
