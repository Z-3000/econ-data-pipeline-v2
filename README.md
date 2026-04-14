# econ-data-pipeline-v2

주가, 거시경제, 원자재, 뉴스 데이터를 여러 API에서 수집한 뒤 공통 스키마로 정규화하고, 품질 검증 후 CSV/Parquet와 InfluxDB v2 bucket에 적재하는 데이터 파이프라인 실습 프로젝트입니다.

현재 목적은 고급 분석 서비스 자체보다 데이터 수집, 저장, 검증, 배치 운영의 기초 체력을 확인하는 데 있습니다. 구조적으로는 이후 Grafana 대시보드, 포트폴리오 분석, 지표 계산, 전략 실험으로 확장할 수 있도록 수집부터 대조 검증까지의 단계를 분리했습니다.

## Project Positioning

- 현재 포지션: 다중 소스 금융/경제 시계열 데이터 수집, 정규화, 검증, 적재 파이프라인 실습.
- 핵심 범위: 주가와 경제지표 수집/정규화/적재를 중심으로 구성하고, 원자재는 지표성 가격 데이터로 함께 다룹니다.
- 확장 범위: 뉴스 수집은 이후 시장 데이터 결합 분석을 위한 확장 기능으로 둡니다.
- 설계 방향: 분석/대시보드 이전 단계의 데이터 기반층을 만들고, 필요하면 분석 기능으로 확장할 수 있게 CLI, DAG, 저장 계층을 분리합니다.

## Project Summary

- 목적: 여러 출처의 시계열 데이터를 공통 스키마로 정리하고 검증 후 시계열 DB에 적재하는 흐름을 구현합니다.
- 소스: yfinance, FRED, ECOS, Naver Search API.
- 처리 방식: raw 수집, canonical 정규화, 품질 검증, InfluxDB 적재, CSV 대 InfluxDB 대조 검증을 단계별로 분리했습니다.
- 오케스트레이션: Airflow DAG로 2010-current 백필, 일일 업데이트, 뉴스 업데이트, DQ 리포트를 구성했습니다.
- 저장소: `data/raw`, `data/canonical`, `data/quarantine`, `logs/dq`, InfluxDB bucket `econ_market_v2_backfill`, `econ_market_v2_live`.

## What This Project Demonstrates

- 외부 API 데이터 수집 자동화.
- 공통 스키마 설계와 canonical CSV/Parquet 생성.
- 적재 전 데이터 품질 검증.
- invalid row와 실패 케이스의 `data/quarantine`, `logs/collection` 분리.
- 검증된 데이터의 InfluxDB v2 적재.
- CSV와 InfluxDB 적재본의 대조 검증.
- Airflow 기반 백필/일일 업데이트/DQ 리포트 배치 구성.
- CLI 기반 운영 명령 구성.

## Why v2

v2는 기존 v1 CSV, processed file, `econ_market` InfluxDB bucket을 표준 적재 기준으로 사용하지 않습니다. v1 데이터는 ticker universe 참고, 장애 사례 비교, sanity check에만 사용합니다.

데이터 처리 원칙은 다음과 같습니다.

- 원천 API에서 새로 수집한 데이터를 v2 표준 적재본의 입력으로 사용합니다.
- canonical file은 이 저장소의 normalizer가 생성한 CSV/Parquet만 사용합니다.
- 검증을 통과한 canonical file만 InfluxDB에 적재합니다.
- 실패, 누락, stale 데이터는 collection log 또는 quarantine으로 분리하고 조용히 canonical output에 섞지 않습니다.

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Source APIs"]
        YF["yfinance\nstock, commodity"]
        FRED["FRED\nUS macro"]
        ECOS["ECOS\nKR macro"]
        NAVER["Naver Search API\nnews"]
    end

    subgraph Pipeline["econ_v2 package"]
        COL["collectors\nraw CSV + collection logs"]
        NORM["normalizers\ncanonical CSV/Parquet"]
        VAL["validators\nschema, key, coverage, value checks"]
        LOAD["loaders\nInfluxDB points"]
        DQ["reports\nDQ JSON/Markdown"]
    end

    subgraph Storage["Storage"]
        RAW["data/raw/{stock,economy,news}/<run>"]
        CANON["data/canonical/{stock,economy,news}"]
        QUAR["data/quarantine"]
        INFLUX["InfluxDB v2\nbackfill/live buckets"]
        LOGS["logs/collection, logs/dq"]
    end

    subgraph Ops["Operations"]
        AF["Airflow DAGs"]
        GRAF["Grafana query docs/dashboard payload"]
    end

    YF --> COL
    FRED --> COL
    ECOS --> COL
    NAVER --> COL
    AF --> COL
    COL --> RAW
    COL --> LOGS
    RAW --> NORM
    NORM --> CANON
    NORM --> QUAR
    CANON --> VAL
    VAL --> LOAD
    LOAD --> INFLUX
    CANON --> DQ
    INFLUX --> DQ
    INFLUX --> GRAF
    DQ --> LOGS
```

## Data Flow

1. Configure universe
   - `config/universe_stock.yaml`: KR/US 주식, ETF, index universe. 현재 active 63개.
   - `config/universe_economy.yaml`: FRED, ECOS, yfinance 경제/원자재 지표. 현재 active 15개.
   - `config/universe_news.yaml`: Naver news keyword. 현재 active 4개.

2. Collect raw data
   - `collect-stock`: yfinance에서 KR/US daily bar를 수집합니다.
   - `collect-fred`: FRED에서 미국 거시 지표를 수집합니다.
   - `collect-ecos`: 한국은행 ECOS에서 한국 거시 지표를 수집합니다.
   - `collect-commodities`: yfinance에서 WTI, gold 등 원자재 가격을 수집합니다.
   - `collect-news`: Naver Search API에서 keyword별 뉴스 문서를 수집합니다.

3. Normalize into canonical files
   - raw CSV를 표준 컬럼, 날짜 형식, key, data status로 정리합니다.
   - invalid row는 `data/quarantine`으로 분리합니다.
   - canonical CSV를 쓰고, Parquet 지원이 있으면 같은 위치에 Parquet도 생성합니다.

4. Validate quality
   - required columns, unique key, 날짜 파싱, numeric parsing, null/empty 값, universe coverage를 검사합니다.
   - stock은 OHLC 관계와 volume rule을 추가로 검사합니다.
   - economy는 indicator frequency와 observation interval gap을 warning으로 남깁니다.
   - news는 published timestamp, link/title 필수값, duplicate key, keyword coverage를 검사합니다.

5. Load to InfluxDB
   - 검증된 canonical CSV만 InfluxDB v2 bucket에 적재합니다.
   - 백필은 `econ_market_v2_backfill`, 운영 업데이트는 `econ_market_v2_live`를 사용합니다.

6. Reconcile and report
   - `validate-csv-vs-influx`가 stock/economy canonical key와 InfluxDB key를 대조합니다.
   - `dq-report`가 최근 품질 검사 결과를 `logs/dq/*.json`과 `logs/dq/*.md`로 저장합니다.

## Canonical Data Contracts

| Dataset | Canonical file | Key | InfluxDB measurement | Main fields |
| --- | --- | --- | --- | --- |
| Stock daily bars | `data/canonical/stock/daily_bars.csv` | `trading_date + symbol + source` | `daily_bars` | `open`, `high`, `low`, `close`, `adj_close`, `volume`, `data_status_code` |
| Economy indicators | `data/canonical/economy/economic_indicators.csv` | `observation_date + indicator_id + source` | `economic_indicators` | `value`, `data_status_code` |
| News articles | `data/canonical/news/news_articles.csv` | `published_at + keyword_id + link + source` | `news` | `title`, `description`, `link`, `originallink`, `count`, `data_status_code` |

자세한 컬럼 계약은 [`docs/schema_contract.md`](docs/schema_contract.md)를 참고합니다.

## Repository Map

```text
config/
  universe_stock.yaml          # KR/US market universe
  universe_economy.yaml        # FRED, ECOS, commodity indicator universe
  universe_news.yaml           # Naver news keyword universe
  airflow_variables.example.json
dags/
  econ_v2_backfill_all.py      # 2010-current manual backfill DAG
  econ_v2_daily_all.py         # twice-daily stock/economy/news update DAG
  econ_v2_news_daily.py        # news-only daily DAG
  econ_v2_dq_report.py         # daily DQ report DAG
src/econ_v2/
  collectors/                  # source API clients and raw CSV writers
  normalizers/                 # raw to canonical converters
  validators/                  # schema, coverage, key, value checks
  loaders/                     # InfluxDB v2 loaders
  reports/                     # DQ report writer
  cli.py                       # single operational CLI entrypoint
data/
  raw/                         # source pull outputs by run
  canonical/                   # validated CSV/Parquet contract layer
  quarantine/                  # invalid rows separated from canonical output
logs/
  collection/                  # per-source collection status JSONL
  dq/                          # validation and DQ report JSON/Markdown
docs/
  architecture.md
  schema_contract.md
  backfill_runbook.md
  airflow_operations.md
  grafana_v2_queries.md
```

## Airflow DAGs

| DAG | Schedule | Role |
| --- | --- | --- |
| `econ_v2_backfill_all` | manual | 2010-current fresh pull, canonical generation, validation, InfluxDB load, CSV vs InfluxDB validation, backfill DQ report |
| `econ_v2_daily_all` | `0 8,16 * * *` Asia/Seoul | rolling daily update into `econ_market_v2_live` |
| `econ_v2_news_daily` | `0 18 * * *` Asia/Seoul | Naver news-only update into `econ_market_v2_live` |
| `econ_v2_dq_report` | `0 9 * * *` | current canonical DQ report |

## Local Setup

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=src python -m econ_v2.cli validate-config
```

API와 적재 기능에는 다음 환경 변수가 필요합니다.

```text
FRED_API_KEY
ECOS_API_KEY or BOK_API_KEY
NAVER_CLIENT_ID
NAVER_CLIENT_SECRET
INFLUXDB_URL
INFLUXDB_ORG
INFLUXDB_TOKEN
ECON_V2_BACKFILL_BUCKET
ECON_V2_LIVE_BUCKET
```

기본값은 [`.env.example`](.env.example)에 있습니다.

## Sample Runs

작은 기간으로 수집, 정규화, 검증을 먼저 확인합니다.

```bash
PYTHONPATH=src python -m econ_v2.cli collect-stock --symbols QQQ --start 2024-01-01 --end 2024-01-10 --raw-dir data/raw/stock/sample
PYTHONPATH=src python -m econ_v2.cli normalize-stock --raw-dir data/raw/stock/sample
PYTHONPATH=src python -m econ_v2.cli validate-stock --symbols QQQ
```

원자재 샘플은 yfinance만 사용하므로 FRED/ECOS API key 없이도 네트워크만 있으면 확인할 수 있습니다.

```bash
PYTHONPATH=src python -m econ_v2.cli collect-commodities --indicator-ids CL=F --start 2024-01-01 --end 2024-01-10 --raw-dir data/raw/economy/sample
PYTHONPATH=src python -m econ_v2.cli normalize-economy --raw-dir data/raw/economy/sample
PYTHONPATH=src python -m econ_v2.cli validate-economy --indicator-ids CL=F
```

검증 후 InfluxDB에 적재합니다.

```bash
PYTHONPATH=src python -m econ_v2.cli create-bucket --bucket econ_market_v2_backfill
PYTHONPATH=src python -m econ_v2.cli load-stock --bucket econ_market_v2_backfill
PYTHONPATH=src python -m econ_v2.cli load-economy --bucket econ_market_v2_backfill
PYTHONPATH=src python -m econ_v2.cli validate-csv-vs-influx --bucket econ_market_v2_backfill --dataset all
PYTHONPATH=src python -m econ_v2.cli dq-report --report-type backfill
```

## Airflow Operation

```bash
cp .env.example .env
mkdir -p logs/airflow
chmod -R a+rwX logs/airflow
docker compose -f docker-compose.airflow.yaml up airflow-init
docker compose -f docker-compose.airflow.yaml up -d airflow-webserver airflow-scheduler
```

Airflow webserver는 sample compose 기준 `http://localhost:8080`에서 열리고, 기본 계정은 `admin / admin`입니다. 외부 노출 전에는 반드시 변경해야 합니다.

운영 세부 절차는 [`docs/airflow_operations.md`](docs/airflow_operations.md), 백필 절차는 [`docs/backfill_runbook.md`](docs/backfill_runbook.md)를 참고합니다.

## Verification Outputs

- Raw 수집 결과: `data/raw/{stock,economy,news}/<run>`
- Canonical 결과: `data/canonical/{stock,economy,news}`
- 예외 데이터: `data/quarantine`
- 검증/DQ 로그: `logs/dq/*.json`, `logs/dq/*.md`
- InfluxDB 조회 확장: `docs/grafana_v2_queries.md`

## Expansion Options

- Grafana 기반 자산/지표 대시보드.
- 종목/지표별 파생 feature 계산.
- 포트폴리오 backtest용 data mart 분리.
- 뉴스와 시장 데이터의 결합 분석.
- 일봉 외 주기 확장.

## Review Points

- 외부 API 수집 자동화: `src/econ_v2/collectors/`
- 공통 스키마와 data status code 정의: `src/econ_v2/schemas.py`
- universe config, directory, bucket 설정 관리: `src/econ_v2/config.py`
- 적재 전 품질 gate와 quarantine 분리: `src/econ_v2/validators/`, `data/quarantine/`
- 검증된 데이터의 InfluxDB 적재: `src/econ_v2/loaders/`
- CSV와 InfluxDB 적재본 대조: `validate-csv-vs-influx`
- Airflow 기반 백필/일일 업데이트/DQ 리포트 구성: `dags/`
- Grafana 조회 확장성: `docs/grafana_v2_queries.md`
