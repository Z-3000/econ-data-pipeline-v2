# Session Handoff - 2026-04-14

작성 시각: 2026-04-14 19:00 KST

## 목적

`econ-data-pipeline-v2`를 새 레포/새 작업폴더에서 구현한다.

기존 프로젝트 `/home/raspi16/01_project/econ`은 참조용이다. 기존 CSV, processed CSV, 기존 InfluxDB bucket `econ_market`은 v2 canonical 생성 입력이나 진실 기준으로 쓰지 않는다.

## 현재 레포

```text
/home/raspi16/01_project/econ-data-pipeline-v2
```

독립 Git repository로 `git init`까지 완료했다. 아직 커밋은 없다.

## 구현된 구조

```text
config/
  universe_stock.yaml
  universe_economy.yaml
  airflow_variables.example.json
dags/
  econ_v2_backfill_all.py
  econ_v2_daily_all.py
  econ_v2_dq_report.py
src/econ_v2/
  cli.py
  config.py
  schemas.py
  collectors/
  normalizers/
  loaders/
  validators/
  reports/
docs/
  architecture.md
  schema_contract.md
  airflow_operations.md
  backfill_runbook.md
docker-compose.airflow.yaml
```

## 주요 결정 및 정책

- stock universe는 기존 `/home/raspi16/01_project/econ/01_scripts/config.py` 기준 active 63개로 시작한다.
- `453530.KS`는 기존 v1 주석에 따라 yfinance unavailable로 보고 `inactive`로 기록했다.
- economy universe는 FRED 10개, ECOS 3개, yfinance commodity 2개, 총 active 15개다.
- stock canonical key는 `trading_date + symbol + source`다.
- economy canonical key는 `observation_date + indicator_id + source`다.
- stock canonical은 `close`와 `adj_close`를 분리한다. 가격 패널은 `close`, 성과/수익률 패널은 `adj_close` 기준이다.
- `asset_type=index`만 `volume=0`을 허용한다.
- 실패, stale, missing 데이터는 canonical에 조용히 섞지 않고 log/quarantine 또는 validator 실패로 드러나야 한다.
- InfluxDB 적재는 canonical CSV만 대상으로 한다.
- Backfill bucket은 `econ_market_v2_backfill`, live bucket은 `econ_market_v2_live`다.

## 중요한 사용자 피드백

사용자가 다음 정책을 명시했다:

> 조용한 에러 보다는 명시적으로 내가 에러를 알 수 있게해

이에 따라 `src/econ_v2/normalizers/economy_indicators.py`에서 raw economy 파일에 `release_date` 또는 `reference_period` 컬럼이 없으면 빈 값으로 자동 보정하지 않는다. 대신 아래처럼 `ValueError`를 발생시킨다.

```text
Economy raw files are missing required columns: ['release_date', 'reference_period']
```

이 정책은 유지해야 한다.

## 구현 내용 요약

- `config/universe_stock.yaml`: active 63개 + inactive 1개 명시.
- `config/universe_economy.yaml`: FRED/ECOS/yfinance commodity universe 명시.
- `src/econ_v2/schemas.py`: canonical 컬럼, key, numeric 컬럼, `data_status_code` 정의.
- `src/econ_v2/collectors/stock_yfinance.py`: yfinance stock raw 수집.
- `src/econ_v2/collectors/commodity_yfinance.py`: yfinance commodity raw 수집.
- `src/econ_v2/collectors/economy_fred.py`: FRED raw 수집. `FRED_API_KEY` 필요.
- `src/econ_v2/collectors/economy_ecos.py`: ECOS raw 수집. `ECOS_API_KEY` 또는 `BOK_API_KEY` 필요.
- `src/econ_v2/normalizers/stock_daily_bars.py`: stock raw -> `data/canonical/stock/daily_bars.csv`.
- `src/econ_v2/normalizers/economy_indicators.py`: economy raw -> `data/canonical/economy/economic_indicators.csv`.
- `src/econ_v2/validators/stock_quality.py`: stock DQ validator. 실패 시 CLI non-zero.
- `src/econ_v2/validators/economy_quality.py`: economy DQ validator. 실패 시 CLI non-zero.
- `src/econ_v2/validators/csv_vs_influx.py`: CSV key와 InfluxDB key 비교 validator.
- `src/econ_v2/loaders/influxdb.py`: bucket create/check, stock/economy canonical load.
- `src/econ_v2/reports/dq_report.py`: DQ JSON/Markdown report 생성.
- `src/econ_v2/cli.py`: Airflow와 로컬 실행 공통 CLI.
- `dags/*.py`: Backfill, daily, DQ DAG skeleton.
- `docker-compose.airflow.yaml`: Airflow Docker Compose 예시.

## 로컬 검증 결과

새 레포 전용 `.venv`를 생성했고, 샘플 실행을 위해 최소 패키지를 설치했다.

```bash
python -m venv .venv
.venv/bin/python -m pip install pandas PyYAML yfinance
```

검증:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli validate-config
```

결과:

```text
stock_active_count = 63
stock_total_count = 64
economy_active_count = 15
ok = true
```

샘플 수집:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli collect-stock --symbols QQQ --start 2024-01-01 --end 2024-01-10 --raw-dir data/raw/stock/sample
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli collect-commodities --indicator-ids CL=F --start 2024-01-01 --end 2024-01-10 --raw-dir data/raw/economy/sample
```

결과:

```text
QQQ raw rows = 6
CL=F raw rows = 6
```

정규화:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli normalize-stock --raw-dir data/raw/stock/sample
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli normalize-economy --raw-dir data/raw/economy/sample
```

결과:

```text
stock canonical rows = 6
economy canonical rows = 6
quarantined_rows = 0
```

validator:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli validate-stock --symbols QQQ
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli validate-economy --indicator-ids CL=F
```

결과:

```text
stock ok = true
economy ok = true
```

명시적 에러 정책 확인:

- `release_date`와 `reference_period`가 없는 임시 raw economy 파일로 normalizer 호출
- 기대대로 `ValueError` 발생

## 생성됐지만 Git 추적 제외되는 산출물

`.gitignore` 정책상 다음은 추적하지 않는다.

- `.venv/`
- `data/raw/**`의 실제 raw 파일
- `data/canonical/**`의 실제 CSV/Parquet
- `logs/**`의 실제 DQ/collection log

단, 디렉터리 유지를 위한 `.gitkeep`은 추적 대상이다.

## 아직 하지 않은 일

- FRED 실제 샘플 수집: API key 필요.
- ECOS 실제 샘플 수집: API key 필요.
- InfluxDB bucket 생성: `INFLUXDB_TOKEN`, `INFLUXDB_ORG`, `INFLUXDB_URL` 필요.
- canonical -> InfluxDB 적재 검증.
- CSV vs InfluxDB 검증.
- Airflow Docker Compose 실제 기동 검증.
- 전체 2010-current backfill.
- 첫 커밋 작성.

## 다음 세션 권장 작업

1. 현재 상태 확인:

```bash
cd /home/raspi16/01_project/econ-data-pipeline-v2
git status --short --untracked-files=all
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli validate-config
```

2. API key가 있으면 FRED/ECOS 샘플 수집부터 실행:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli collect-fred --indicator-ids DGS10 --start 2024-01-01 --end 2024-01-10 --raw-dir data/raw/economy/sample_fred
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli collect-ecos --indicator-ids ECOS:901Y009:0:M --start 2024-01-01 --end 2024-03-31 --raw-dir data/raw/economy/sample_ecos
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli normalize-economy --raw-dir data/raw/economy/sample_fred
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli validate-economy --indicator-ids DGS10
```

주의: `normalize-economy`는 지정한 raw dir만 기준으로 canonical을 덮어쓴다. 여러 source 샘플을 합쳐 검증하려면 같은 raw dir에 모은 뒤 실행한다.

3. InfluxDB 설정이 있으면 bucket/load/CSV-vs-Influx 검증:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli create-bucket --bucket econ_market_v2_backfill
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli load-stock --bucket econ_market_v2_backfill
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli load-economy --bucket econ_market_v2_backfill
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli validate-csv-vs-influx --bucket econ_market_v2_backfill
```

4. Airflow Docker Compose 기동 검증:

```bash
cp .env.example .env
docker compose -f docker-compose.airflow.yaml up airflow-init
docker compose -f docker-compose.airflow.yaml up -d airflow-webserver airflow-scheduler
```

## 다음 세션 프롬프트

```text
이전 세션에서 `/home/raspi16/01_project/econ-data-pipeline-v2` 새 레포를 scaffold했고, v2 data pipeline 기본 구현을 진행했다.

먼저 `/home/raspi16/01_project/econ-data-pipeline-v2/docs/session_handoff_2026-04-14.md`를 읽고 현재 상태를 이어서 파악해라.

중요 정책:
- 기존 `/home/raspi16/01_project/econ`은 참조용이다.
- 기존 CSV/processed/InfluxDB `econ_market`은 v2 canonical 생성 입력이나 진실 기준으로 쓰지 마라.
- 실패/stale/missing을 canonical에 조용히 섞지 마라.
- 특히 economy raw에 `release_date` 또는 `reference_period` 컬럼이 없으면 빈 값으로 자동 보정하지 말고 명시적으로 실패시켜라.
- 전체 2010-current backfill은 샘플 수집/정규화/검증과 InfluxDB 연결 검증 후 실행해라.

다음 작업:
1. `git status --short --untracked-files=all`와 `PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli validate-config`로 상태를 확인한다.
2. FRED/ECOS API key가 설정되어 있으면 작은 기간 샘플 수집/정규화/검증을 먼저 통과시킨다.
3. InfluxDB 환경변수가 설정되어 있으면 `econ_market_v2_backfill` bucket 생성, canonical load, CSV vs InfluxDB 검증을 수행한다.
4. Airflow Docker Compose 기동 및 DAG parse를 검증한다.
5. 모든 샘플 검증이 통과한 뒤에만 2010-current 전체 backfill로 확장한다.
```

