# Session Handoff - 2026-04-14 #2

작성 시각: 2026-04-14 20:35 KST 전후

## 목적

이 문서는 `/home/raspi16/01_project/econ-data-pipeline-v2` v2 pipeline의 세 번째 인수인계 기록이다.

이전 문서:

- `docs/session_handoff_2026-04-14_1.md`

이번 세션에서는 이전 handoff의 남은 작업 중 아래를 이어서 진행했다.

- Airflow `econ_v2_daily_all` 스케줄을 KST 기준 `0 8,16 * * *`로 수정
- Airflow DAG 및 Airflow core/UI timezone을 `Asia/Seoul`로 맞춤
- v1 Naver 뉴스 수집 방식을 조사하고 v2 raw/canonical/quarantine/validator/loader 구조로 이식
- 뉴스 전용 18:00 KST 자동 수집 DAG 추가 및 unpause
- Grafana port 3000에 v2 InfluxDB bucket 조회 dashboard 추가
- Grafana query 문서 및 dashboard payload 문서화
- validate-config, Airflow DAG parse, 뉴스 샘플 수집/정규화/검증 수행

## 계속 유지해야 할 정책

- 기존 `/home/raspi16/01_project/econ`은 참조용이다.
- 기존 CSV/processed/InfluxDB `econ_market`은 v2 canonical 생성 입력이나 진실 기준으로 쓰지 않는다.
- 실패/stale/missing을 canonical에 조용히 섞지 않는다.
- economy raw에 `release_date` 또는 `reference_period` 컬럼이 없으면 빈 값으로 자동 보정하지 말고 명시적으로 실패시킨다.
- v2 backfill canonical은 이미 검증 후 `econ_market_v2_backfill`에 적재했고 CSV vs InfluxDB key 검증까지 통과했다.
- `econ_v2_backfill_all` DAG를 무심코 trigger하지 않는다. 이미 full backfill이 끝났으므로 다시 돌 수 있다.
- token/API key는 문서나 로그에 노출하지 않는다.

## 현재 주요 상태

검증된 full backfill 상태는 이전 세션과 동일하다.

```text
stock canonical rows = 223071
stock quarantine rows = 751
economy canonical rows = 27880
economy quarantine rows = 479
econ_market_v2_backfill stock/economy CSV vs InfluxDB 검증 ok=true
```

Airflow 현재 상태:

```text
econ_v2_backfill_all | is_paused=True
econ_v2_daily_all    | is_paused=False
econ_v2_dq_report    | is_paused=True
econ_v2_news_daily   | is_paused=False
```

주의:

- `is_paused=True`면 Airflow 자동 수집이 실행되지 않는다.
- `econ_v2_daily_all`은 자동 실행되도록 unpause 상태다.
- `econ_v2_news_daily`는 자동 실행되도록 unpause 상태다.
- `econ_v2_backfill_all`은 여전히 paused 상태다.

## Airflow 변경

### `econ_v2_daily_all`

파일:

- `dags/econ_v2_daily_all.py`

변경:

- `pendulum.timezone("Asia/Seoul")` 사용
- `start_date=pendulum.datetime(2026, 4, 14, tz=LOCAL_TZ)`
- `schedule_interval="0 8,16 * * *"`
- 기존 stock/economy daily flow에 news daily flow도 포함

현재 Airflow details:

```text
schedule_interval = 0 8,16 * * *
timetable_description = At 08:00 and 16:00
next_dagrun = 2026-04-14T07:00:00+00:00
next_dagrun_create_after = 2026-04-14T23:00:00+00:00
```

해석:

- `next_dagrun`은 논리 실행일이다.
- 실제 다음 생성 기준인 `next_dagrun_create_after`는 `2026-04-14T23:00:00+00:00`이다.
- 이는 `2026-04-15 08:00 KST`다.

### `econ_v2_news_daily`

파일:

- `dags/econ_v2_news_daily.py`

새로 추가한 뉴스 전용 DAG다.

구성:

```text
create_or_check_live_bucket
collect_naver_news
normalize_news_articles
validate_news_articles
load_news_to_influx_v2
write_daily_dq_report
```

스케줄:

```text
schedule_interval = 0 18 * * *
timetable_description = At 18:00
```

현재 Airflow details:

```text
next_dagrun = 2026-04-14T09:00:00+00:00
next_dagrun_create_after = 2026-04-15T09:00:00+00:00
```

해석:

- 첫 실제 자동 실행 기준은 `2026-04-15T09:00:00+00:00`이다.
- 이는 `2026-04-15 18:00 KST`다.
- 오늘 `2026-04-14 18:00 KST`는 이미 지난 시각이라 catchup 없이 새 자동 실행을 만들지 않는다.

### Docker Compose timezone

파일:

- `docker-compose.airflow.yaml`

추가:

```yaml
AIRFLOW__CORE__DEFAULT_TIMEZONE: Asia/Seoul
AIRFLOW__WEBSERVER__DEFAULT_UI_TIMEZONE: Asia/Seoul
TZ: Asia/Seoul
```

컨테이너 재생성 후 확인:

```text
airflow config get-value core default_timezone = Asia/Seoul
airflow config get-value webserver default_ui_timezone = Asia/Seoul
```

### Airflow 주의사항

Docker Compose 컨테이너 재생성 중 이전 metadata DB에 남아 있던 `econ_v2_daily_all`의 예전 scheduled run 하나가 실행 시도됐다.

```text
run_id = scheduled__2026-04-13T08:30:00+00:00
state = failed
```

확인된 영향:

- `create_or_check_live_bucket` 단계에서 실패로 끝났다.
- stock/economy/news 수집 단계까지 가지 않았다.
- backfill DAG는 trigger되지 않았다.

현재 `econ_v2_news_daily` queued/running run은 없다.

## 뉴스 수집 v2 이식

v1 조사 결과:

- 구현: `/home/raspi16/01_project/econ/01_scripts/01_data_collector.py`의 `collect_naver_news()`
- 설정: `/home/raspi16/01_project/econ/01_scripts/config.py`
- API: `https://openapi.naver.com/v1/search/news.json`
- 인증: `NAVER_CLIENT_ID`, `NAVER_CLIENT_SECRET`
- 키워드: `경제`, `부동산`, `반도체`, `코스피`
- 요청: 키워드별 `display=5`, `sort=sim`
- v1 저장: `data/news/news.csv` append 및 InfluxDB `news` measurement

v2 구현:

- `config/universe_news.yaml`
- `src/econ_v2/collectors/news_naver.py`
- `src/econ_v2/normalizers/news_articles.py`
- `src/econ_v2/validators/news_quality.py`
- `src/econ_v2/loaders/influxdb.py`의 `load_news_to_influx()`
- `src/econ_v2/cli.py`의 `collect-news`, `normalize-news`, `validate-news`, `load-news`
- `src/econ_v2/schemas.py`의 news schema/key
- `docs/news_v2_migration.md`
- `docs/schema_contract.md` news contract 추가
- `.env.example`에 `NAVER_CLIENT_ID`, `NAVER_CLIENT_SECRET` 추가

중요 정책:

- v1 뉴스 CSV를 v2 canonical truth로 가져오지 않았다.
- Naver API 실패/no-data는 canonical 행으로 만들지 않는다.
- raw schema가 깨지면 normalizer가 명시적으로 실패한다.
- `published_at`, `keyword_id`, `keyword`, `source`, `title`, `link`, `fetched_at` parse/null 실패와 duplicate key는 quarantine으로 분리한다.
- `validate-news`는 비어 있는 canonical을 `coverage-mode != none`에서 실패 처리하도록 했다.

뉴스 canonical key:

```text
published_at + keyword_id + link + source
```

뉴스 InfluxDB measurement:

```text
news
```

주요 tags/fields:

```text
tags: keyword_id, keyword, source
fields: title, description, link, originallink, count, data_status_code
time: published_at
```

## Grafana 연동

Grafana health:

```text
http://127.0.0.1:3000/api/health
database=ok
version=13.0.0
```

InfluxDB health:

```text
http://127.0.0.1:8086/health
status=pass
version=v2.8.0
```

기존 Grafana datasource:

```text
name = influxdb
uid = cfhgctx1dg8hsf
url = http://127.0.0.1:8086
defaultBucket = econ_market
organization = my-org
version = Flux
```

주의:

- 기존 datasource의 default bucket은 `econ_market`이다.
- 새 dashboard query는 bucket variable을 사용해 `econ_market_v2_backfill` 또는 `econ_market_v2_live`를 명시 조회한다.
- datasource token은 수정/출력/문서화하지 않았다.

새 Grafana dashboard:

```text
uid = econ-v2-overview
title = Econ v2 Backfill and Live Overview
local URL = http://localhost:3000/d/econ-v2-overview/econ-v2-backfill-and-live-overview
remote candidate URL = http://100.112.72.127:3000/d/econ-v2-overview/econ-v2-backfill-and-live-overview
```

추가 문서:

- `docs/grafana_v2_queries.md`
- `docs/grafana_v2_dashboard_payload.json`

Grafana datasource API query로 `econ_market_v2_backfill`의 `daily_bars` 조회가 HTTP 200으로 응답하는 것을 확인했다.

## 수행한 검증

로컬 Python:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m compileall -q src/econ_v2 dags
```

결과:

```text
ok
```

Config:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli validate-config
```

결과:

```text
ok=true
stock_active_count=63
stock_total_count=64
economy_active_count=15
news_active_count=4
stock_markets=KR,US
economy_sources=ECOS,FRED,yfinance
news_sources=NAVER
```

Naver news sample:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli collect-news --keywords economy --display 1 --raw-dir data/raw/news/sample_api
```

초기 sandbox 내부 실행은 DNS 실패:

```text
Failed to resolve 'openapi.naver.com'
```

network escalated 재실행 결과:

```text
ok=true
requested_keywords=1
successful_keywords=1
rows=1
```

Normalize:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli normalize-news --raw-dir data/raw/news/sample_api
```

결과:

```text
input_files=1
rows=1
quarantined_rows=0
```

Validate:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli validate-news --coverage-mode present
```

결과:

```text
ok=true
row_count=1
duplicate_count=0
date_parse_fail_count=0
errors=[]
```

DQ report:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli dq-report --report-type daily
```

결과:

```text
ok=true
```

Airflow:

```bash
docker compose -f docker-compose.airflow.yaml exec -T airflow-scheduler airflow dags list-import-errors
```

결과:

```text
No data found
```

## 생성/수정한 주요 파일

신규:

- `config/universe_news.yaml`
- `data/raw/news/.gitkeep`
- `data/canonical/news/.gitkeep`
- `dags/econ_v2_news_daily.py`
- `docs/grafana_v2_dashboard_payload.json`
- `docs/grafana_v2_queries.md`
- `docs/news_v2_migration.md`
- `docs/grafana_portfolio_improvement_plan.md`
- `src/econ_v2/collectors/news_naver.py`
- `src/econ_v2/normalizers/news_articles.py`
- `src/econ_v2/validators/news_quality.py`

수정:

- `.env.example`
- `config/universe_news.yaml`
- `dags/econ_v2_daily_all.py`
- `docker-compose.airflow.yaml`
- `docs/airflow_operations.md`
- `docs/schema_contract.md`
- `src/econ_v2/cli.py`
- `src/econ_v2/config.py`
- `src/econ_v2/loaders/influxdb.py`
- `src/econ_v2/schemas.py`

## 다음 세션 권장 작업

1. Airflow 자동 실행 상태 확인:

```bash
docker compose -f docker-compose.airflow.yaml exec -T airflow-scheduler airflow dags list
docker compose -f docker-compose.airflow.yaml exec -T airflow-scheduler airflow dags list-runs -d econ_v2_daily_all -s 2026-04-14 -o table
docker compose -f docker-compose.airflow.yaml exec -T airflow-scheduler airflow dags list-runs -d econ_v2_news_daily -s 2026-04-14 -o table
```

2. `econ_v2_daily_all` 첫 자동 실행 후 확인:

- 예상 실제 실행 기준: `2026-04-15 08:00 KST`
- `econ_market_v2_live`에 stock/economy/news가 적재됐는지 확인
- `validate-csv-vs-influx --bucket econ_market_v2_live --dataset all`은 현재 stock/economy만 비교한다. news CSV vs InfluxDB validator는 아직 없다.

3. `econ_v2_news_daily` 첫 자동 실행 후 확인:

- 예상 실제 실행 기준: `2026-04-15 18:00 KST`
- news raw/canonical/quarantine/log 확인
- `econ_market_v2_live` measurement `news` 확인
- Grafana `News Count` panel 확인

4. Grafana dashboard 개선:

- `docs/grafana_portfolio_improvement_plan.md`를 기준으로 dashboard를 portfolio-quality로 개선
- 기존 v1 dashboard 디자인을 참고하되 v1 `econ_market` bucket을 truth로 쓰지 않는다.

5. 첫 커밋 준비:

- 현재 repository는 아직 scaffold 전체가 untracked 상태다.
- `.env`, `.venv`, raw/canonical/quarantine/log 산출물, `*.csv`, `*.jsonl`, `*.parquet`은 `.gitignore`에 의해 제외된다.
- tracked 대상에는 code/config/docs/.gitkeep만 포함한다.

## 다음 세션 프롬프트

```text
이전 세션에서 `/home/raspi16/01_project/econ-data-pipeline-v2` v2 pipeline의 Airflow schedule, Naver news v2 이식, Grafana v2 dashboard 연동을 진행했다.

먼저 `/home/raspi16/01_project/econ-data-pipeline-v2/docs/session_handoff_2026-04-14_2.md`를 읽고 현재 상태를 이어서 파악해라.

중요 정책:
- 기존 `/home/raspi16/01_project/econ`은 참조용이다.
- 기존 CSV/processed/InfluxDB `econ_market`은 v2 canonical 생성 입력이나 진실 기준으로 쓰지 마라.
- 실패/stale/missing을 canonical에 조용히 섞지 마라.
- economy raw에 `release_date` 또는 `reference_period` 컬럼이 없으면 빈 값으로 자동 보정하지 말고 명시적으로 실패시켜라.
- v2 backfill canonical은 이미 검증 후 `econ_market_v2_backfill`에 적재했고 CSV vs InfluxDB key 검증까지 통과했다.
- `econ_v2_backfill_all` DAG를 무심코 trigger하지 마라.
- token/API key는 노출하지 마라.

현재 Airflow 상태:
- `econ_v2_backfill_all`: paused
- `econ_v2_daily_all`: unpaused, KST 08:00/16:00
- `econ_v2_dq_report`: paused
- `econ_v2_news_daily`: unpaused, KST 18:00

다음 작업:
1. Airflow 첫 자동 daily/news run 결과를 확인하라.
2. `econ_market_v2_live` 적재 상태를 검증하라.
3. Grafana `econ-v2-overview` dashboard의 panel을 portfolio-quality로 개선하라.
4. 필요하면 news CSV vs InfluxDB validator를 추가하라.
```
