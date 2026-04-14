# Session Handoff - 2026-04-14 #1

작성 시각: 2026-04-14 19:55 KST 전후

## 목적

이 문서는 `/home/raspi16/01_project/econ-data-pipeline-v2` 새 레포의 두 번째 세션 인수인계 기록이다.

이전 세션에서 기본 scaffold와 v2 data pipeline skeleton을 만들었고, 이번 세션에서는 다음을 진행했다.

- `.env` 기반 API/InfluxDB 설정 로딩 확인
- FRED/ECOS/yfinance 샘플 수집, 정규화, 검증
- InfluxDB `econ_market_v2_backfill` bucket 생성 및 샘플 적재/검증
- Airflow Docker Compose 기동 및 DAG parse 확인
- 2010-01-01부터 2026-04-14까지 full backfill 수집, 정규화, 검증, InfluxDB 적재
- full canonical CSV vs InfluxDB key 검증
- 진행 중 드러난 validator/normalizer/loader/Airflow 운영 이슈 수정

## 현재 레포

```text
/home/raspi16/01_project/econ-data-pipeline-v2
```

독립 Git repository이며 아직 첫 커밋은 없다. `git status --short --untracked-files=all` 기준 scaffold 파일들이 모두 untracked 상태다.

`.gitignore` 정책상 다음 실제 산출물은 추적하지 않는다.

- `.env`
- `.venv/`
- `data/raw/**`
- `data/canonical/**`
- `data/quarantine/**`
- `logs/**`
- `*.csv`, `*.jsonl`, `*.parquet`

단, `.gitkeep`은 추적 대상이다.

## 주요 결정 및 정책

- 기존 `/home/raspi16/01_project/econ`은 참조용이다.
- 기존 CSV, processed CSV, 기존 InfluxDB bucket `econ_market`은 v2 canonical 생성 입력이나 진실 기준으로 쓰지 않는다.
- 실패, stale, missing 데이터를 canonical에 조용히 섞지 않는다.
- economy raw에 `release_date` 또는 `reference_period` 컬럼이 없으면 빈 값으로 자동 보정하지 않고 명시적으로 실패시킨다.
- stock canonical key는 `trading_date + symbol + source`다.
- economy canonical key는 `observation_date + indicator_id + source`다.
- stock canonical은 `close`와 `adj_close`를 분리한다.
- `asset_type=index`만 `volume=0`을 허용한다.
- InfluxDB 적재는 검증 통과한 canonical CSV만 대상으로 한다.
- Backfill bucket은 `econ_market_v2_backfill`, live bucket은 `econ_market_v2_live`다.
- 전체 2010-current backfill은 샘플 수집/정규화/검증과 InfluxDB 연결 검증 후에만 실행한다.

## 중요한 사용자 피드백

사용자 정책:

```text
조용한 에러 보다는 명시적으로 내가 에러를 알 수 있게해
```

이번 세션에서 이 정책을 추가 반영했다.

- collector가 일부/전체 실패해도 exit 0으로 끝나던 문제를 수정했다.
- collection 결과에서 요청 수와 성공 수가 다르면 CLI가 `ok=false`와 non-zero exit로 실패한다.
- FRED/ECOS 요청 실패 로그에 API key가 들어갈 가능성이 있어 error 메시지에서 key를 `<redacted>` 처리하도록 수정했다.
- stock 원천 데이터의 OHLC 위반, non-index zero volume, negative volume은 canonical에 넣지 않고 quarantine으로 분리하도록 수정했다.

## 구현 내용 요약

이번 세션에서 변경된 주요 파일:

- `src/econ_v2/cli.py`
  - collection command 결과를 `_exit_for_collection()`으로 판정.
  - requested/successful count가 다르면 non-zero exit.
  - `load-stock`, `load-economy` 기본 batch size를 5000에서 1000으로 낮춤.

- `src/econ_v2/collectors/economy_fred.py`
  - `_safe_error()` 추가.
  - FRED API key가 exception/log에 노출되지 않도록 redaction.

- `src/econ_v2/collectors/economy_ecos.py`
  - `_safe_error()` 추가.
  - ECOS/BOK API key가 exception/log에 노출되지 않도록 redaction.

- `src/econ_v2/normalizers/stock_daily_bars.py`
  - quarantine reason을 누적 기록하도록 개선.
  - required/null/numeric parse failure 외에 아래도 quarantine 처리:
    - `low > high`
    - `open`이 `low/high` 범위 밖
    - `close`가 `low/high` 범위 밖
    - negative volume
    - non-index zero volume

- `src/econ_v2/validators/csv_vs_influx.py`
  - pandas `itertuples()`가 `_date` leading underscore 컬럼명을 보존하지 않아 생긴 bug 수정.
  - Flux query에 `pivot()` 추가해 warning 완화.

- `src/econ_v2/loaders/influxdb.py`
  - `INFLUXDB_TIMEOUT_MS` env 지원.
  - 기본 timeout은 120000ms.

- `src/econ_v2/reports/dq_report.py`
  - 기존에는 최근 20개 JSON 리포트 전체를 집계해 과거 실패 실험 리포트 때문에 `dq-report`가 false가 됐다.
  - check family별 최신 리포트만 집계하도록 수정.

- `config/universe_economy.yaml`
  - `ECOS:200Y102::Q`가 빈 item code로 ECOS 세부 항목 53개 전체를 반환해 key duplicate를 만들었다.
  - 단일 지표로 확정:
    - `indicator_id: ECOS:200Y102:10111:Q`
    - `indicator_name: 한국 GDP 성장률(실질, 계절조정, 전기비)`
    - `item_code: "10111"`
    - `unit: percent`

- `docker-compose.airflow.yaml`
  - `airflow-init`에서 `airflow db migrate` 실패가 `|| true`로 묻히던 문제를 완화.
  - user create 실패만 `|| true` 처리하도록 수정.

- `.env.example`
  - `AIRFLOW_UID=50000` 명시.

- `docs/airflow_operations.md`
  - Airflow 로그 볼륨 권한 안내를 `chmod -R a+rwX logs/airflow`로 보강.

## 검증 결과

### 1. config

실행:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli validate-config
```

결과:

```text
ok = true
stock_active_count = 63
stock_total_count = 64
economy_active_count = 15
stock_markets = KR, US
economy_sources = ECOS, FRED, yfinance
```

### 2. `.env` 기반 API 값 처리

초기에는 현재 shell 환경변수만 보면 FRED/ECOS/InfluxDB 값이 unset이었다.

확인 결과:

- `.env` 파일에는 실제 key/token 값이 있었다.
- `src/econ_v2/config.py`는 `python-dotenv`가 설치되어 있으면 `.env`를 읽도록 구현되어 있었다.
- 하지만 venv에 `python-dotenv`, `influxdb-client`, `pyarrow`가 빠져 있어 CLI에서 `.env` 기반 처리가 불완전했다.

조치:

```bash
.venv/bin/python -m pip install -r requirements.txt
```

이후 CLI에서 값 노출 없이 set/unset만 확인했을 때:

```text
FRED_API_KEY=set
ECOS_API_KEY=unset
BOK_API_KEY=set
INFLUXDB_TOKEN=set
INFLUXDB_ORG=set
INFLUXDB_URL=set
ECON_V2_BACKFILL_BUCKET=unset
ECON_V2_LIVE_BUCKET=unset
backfill_bucket=econ_market_v2_backfill
live_bucket=econ_market_v2_live
```

주의:

- `.env`에는 `INFLUXDB_BUCKET=econ_market` 같은 v1 성격 값도 남아 있다.
- v2 loader는 `ECON_V2_BACKFILL_BUCKET`/`ECON_V2_LIVE_BUCKET` 기본값을 사용하므로 `econ_market`을 v2 truth로 쓰지 않았다.

### 3. 샘플 수집/정규화/검증

FRED/ECOS 샘플:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli collect-fred --indicator-ids DGS10 --start 2024-01-01 --end 2024-01-10 --raw-dir data/raw/economy/sample_api
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli collect-ecos --indicator-ids ECOS:901Y009:0:M --start 2024-01-01 --end 2024-03-31 --raw-dir data/raw/economy/sample_api
```

초기 sandbox 내부 실행은 DNS/network 제한으로 실패했다.

오류:

```text
Failed to resolve 'api.stlouisfed.org'
Failed to resolve 'ecos.bok.or.kr'
```

조치:

- network 필요 command를 escalated로 재실행.
- FRED 샘플 8행 성공.
- ECOS 샘플 3행 성공.

정규화:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli normalize-economy --raw-dir data/raw/economy/sample_api
```

결과:

```text
input_files = 2
rows = 10
quarantined_rows = 1
```

quarantine 1행은 FRED `2024-01-01` 결측값이었다. canonical에는 섞이지 않았다.

검증:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli validate-economy --indicator-ids DGS10 ECOS:901Y009:0:M
```

결과:

```text
ok = true
row_count = 10
duplicate_count = 0
missing = []
```

### 4. InfluxDB 샘플 적재/검증

bucket 생성:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli create-bucket --bucket econ_market_v2_backfill
```

결과:

```text
bucket = econ_market_v2_backfill
created = true
```

샘플 적재:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli load-stock --bucket econ_market_v2_backfill
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli load-economy --bucket econ_market_v2_backfill
```

결과:

```text
stock rows = 6
economy rows = 10
```

CSV vs InfluxDB 검증에서 validator bug가 발견됐다.

오류:

```text
AttributeError: 'Pandas' object has no attribute '_date'
```

원인:

- pandas `itertuples()`가 `_date`처럼 leading underscore 컬럼명을 namedtuple attribute로 보존하지 않았다.

조치:

- 컬럼명을 `date`로 바꾸고 `itertuples(index=False, name=None)`로 안전하게 처리.
- Flux query에 `pivot()` 추가.

재검증:

```text
stock csv_key_count = 6, influx_key_count = 6, missing = [], extra = []
economy csv_key_count = 10, influx_key_count = 10, missing = [], extra = []
ok = true
```

### 5. Airflow Docker Compose 및 DAG parse

초기 실행:

```bash
docker compose -f docker-compose.airflow.yaml up airflow-init
```

첫 오류:

```text
PermissionError: [Errno 13] Permission denied: '/opt/airflow/logs/scheduler'
```

원인:

- `logs/airflow` bind mount가 host에서 `nobody:nogroup` 755로 만들어져 Airflow container user가 하위 로그 디렉터리를 만들 수 없었다.
- `airflow-init` command가 `airflow db migrate && airflow users create ... || true` 구조라 초기화 실패가 exit 0으로 묻혔다.

조치:

- `logs/airflow` 재생성 및 권한 조정.
- `airflow-init` command를 `airflow db migrate && (airflow users create ... || true)`로 수정.
- `AIRFLOW_UID=1000`도 시도했으나 Airflow image 안에 UID 1000 passwd entry가 없어 실패:

```text
AirflowConfigException: The user that Airflow is running as has no username
```

최종 운영 방향:

- 기본 `AIRFLOW_UID=50000` 유지.
- host bind mount log directory에 `chmod -R a+rwX logs/airflow` 적용.

정상 init 이후:

```bash
docker compose -f docker-compose.airflow.yaml up -d airflow-webserver airflow-scheduler
docker compose -f docker-compose.airflow.yaml exec -T airflow-scheduler airflow dags list
docker compose -f docker-compose.airflow.yaml exec -T airflow-scheduler airflow dags list-import-errors
```

결과:

```text
econ_v2_backfill_all
econ_v2_daily_all
econ_v2_dq_report
No data found
```

UI 확인 중 추가 이슈:

- Airflow UI DAGs 화면에 아무것도 안 보인다고 사용자 보고.
- scheduler CLI에서는 DAG가 보였고 import error는 없었다.
- scheduler log에 다시 permission error가 반복되고 있었다.

오류:

```text
PermissionError: [Errno 13] Permission denied: '/opt/airflow/logs/scheduler/2026-04-14/econ_v2_*.py.log'
```

조치:

```bash
chmod -R a+rwX logs/airflow
docker compose -f docker-compose.airflow.yaml restart airflow-scheduler airflow-webserver
```

이후 컨테이너 기준:

```text
econ_v2_backfill_all | is_paused=True
econ_v2_daily_all    | is_paused=True
econ_v2_dq_report    | is_paused=True
No import errors
```

사용자 UI에서도 최종적으로 DAG 3개가 보였다.

주의:

- DAG 3개는 paused 상태다.
- full backfill은 이미 CLI로 완료했으므로, `econ_v2_backfill_all`을 Airflow에서 바로 trigger하면 다시 full backfill이 돈다.

### 6. Full backfill

full backfill 기간:

```text
2010-01-01 to 2026-04-14
```

#### Stock full raw collection

KR:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli collect-stock --market KR --start 2010-01-01 --end 2026-04-14 --raw-dir data/raw/stock/backfill_20260414
```

결과:

```text
requested_symbols = 26
successful_symbols = 26
rows = 85990
ok = true
```

US:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli collect-stock --market US --start 2010-01-01 --end 2026-04-14 --raw-dir data/raw/stock/backfill_20260414
```

결과:

```text
requested_symbols = 37
successful_symbols = 37
rows = 137832
ok = true
```

#### Stock normalize/validate

초기 정규화:

```text
input_files = 63
rows = 223822
quarantined_rows = 0
```

초기 validator 실패:

```text
open_outside_low_high = 2
close_outside_low_high = 28
zero_volume_only_allowed_for_index = 721
ok = false
```

원인:

- Yahoo/yfinance 원천 raw에 OHLC 범위 위반 행과 non-index zero volume 행이 실제로 존재했다.
- 정책상 canonical에 조용히 섞으면 안 된다.

조치:

- stock normalizer에서 해당 row들을 quarantine으로 분리.

재정규화 결과:

```text
input_files = 63
rows = 223071
quarantined_rows = 751
```

재검증:

```text
ok = true
row_count = 223071
observed_count = 63
missing = []
duplicate_count = 0
open_outside_low_high = 0
close_outside_low_high = 0
non_index_zero_volume_count = 0
```

#### Economy full raw collection

FRED:

```text
requested_indicators = 10
successful_indicators = 10
rows = 19720
ok = true
```

ECOS 첫 시도:

```text
requested_indicators = 3
successful_indicators = 3
rows = 3762
ok = true
```

yfinance commodities:

```text
requested_indicators = 2
successful_indicators = 2
rows = 8185
ok = true
```

#### Economy normalize/validate 첫 시도

정규화:

```text
input_files = 15
rows = 31188
quarantined_rows = 479
```

validator 실패:

```text
duplicate_count = 3308
duplicate indicator = ECOS:200Y102::Q
ok = false
```

원인:

- `ECOS:200Y102::Q`의 item code가 빈 값이라 ECOS API가 53개 세부 GDP 지표 전체를 반환.
- canonical key는 `observation_date + indicator_id + source`라 분기별 여러 행이 같은 key로 충돌.
- dedupe로 해결할 문제가 아니라 universe definition을 명시해야 하는 문제.

조치:

- `ECOS:200Y102::Q`를 `ECOS:200Y102:10111:Q`로 변경.
- item code `10111`은 `국내총생산(GDP)(실질, 계절조정, 전기비)` 항목이다.
- 새 raw directory `data/raw/economy/backfill_20260414_fixed`로 FRED/ECOS/commodity를 재수집.

ECOS 재수집 결과:

```text
requested_indicators = 3
successful_indicators = 3
rows = 454
ok = true
```

재정규화:

```text
input_files = 15
rows = 27880
quarantined_rows = 479
```

재검증:

```text
ok = true
row_count = 27880
observed_count = 15
missing = []
duplicate_count = 0
date_parse_fail_count = 0
numeric_parse_fail_count.value = 0
```

### 7. Full InfluxDB load and CSV vs InfluxDB validation

초기 stock full load는 InfluxDB write timeout으로 실패했다.

첫 오류:

```text
ReadTimeoutError: HTTPConnectionPool(host='localhost', port=8086): Read timed out
```

두 번째 오류:

```text
InfluxDB 500 internal error
unexpected error writing points to database: timeout
```

원인:

- full stock 223k rows를 Raspberry Pi 로컬 InfluxDB에 큰 batch로 쓰면서 InfluxDB write timeout 발생.
- 일부 chunk가 이미 들어갔을 수 있으나 같은 point key/time/tag/field 재쓰기라 재시도는 idempotent한 것으로 판단.

조치:

- `INFLUXDB_TIMEOUT_MS=120000` 지원 추가.
- 기본 batch size를 1000으로 낮춤.
- 실제 full stock load는 `--batch-size 100`으로 실행.
- Airflow/Postgres container가 리소스를 잡고 있어 잠시 중지 후 재시도.

최종 stock load:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli load-stock --bucket econ_market_v2_backfill --batch-size 100
```

결과:

```text
rows = 223071
```

최종 economy load:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli load-economy --bucket econ_market_v2_backfill --batch-size 100
```

결과:

```text
rows = 27880
```

CSV vs InfluxDB full validation:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli validate-csv-vs-influx --bucket econ_market_v2_backfill --dataset all
```

결과:

```text
ok = true

stock:
csv_key_count = 223071
influx_key_count = 223071
csv_vs_influx_missing = []
csv_vs_influx_extra = []

economy:
csv_key_count = 27880
influx_key_count = 27880
csv_vs_influx_missing = []
csv_vs_influx_extra = []
```

DQ report:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli dq-report --report-type backfill
```

결과:

```text
json_path = logs/dq/backfill_20260414.json
markdown_path = logs/dq/backfill_20260414.md
ok = true
```

## 현재 Airflow 상태

Airflow 접속:

```text
http://100.112.72.127:8080/
```

또는 host 로컬:

```text
http://localhost:8080/
```

기본 로그인:

```text
username = admin
password = admin
```

현재 DAGs UI에서 보이는 항목:

```text
econ_v2_backfill_all
econ_v2_daily_all
econ_v2_dq_report
```

현재 스케줄:

```text
econ_v2_backfill_all: schedule None, 수동 실행 전용
econ_v2_daily_all: schedule_interval "30 8 * * *"
econ_v2_dq_report: schedule_interval "0 9 * * *"
```

주의:

- Airflow는 기본 timezone 표시가 UTC라 `30 8 * * *`가 UI에서 KST 기준 17:30처럼 보였다.
- v1의 “아침 8시, 오후 4시 종가 확인/수집” 패턴과 지금 v2는 다르다.
- 다음 세션에서 `econ_v2_daily_all` 스케줄을 KST 기준 `0 8,16 * * *`로 변경하고 DAG timezone을 `Asia/Seoul`로 명시해야 한다.
- `econ_v2_backfill_all`은 full backfill이 이미 CLI로 완료됐으므로 당장 trigger하지 않는 것이 좋다.

## InfluxDB 포트 및 접속 방법

현재 v2 CLI가 사용하는 설정:

```text
INFLUXDB_URL=http://localhost:8086
INFLUXDB_ORG=my-org
bucket=econ_market_v2_backfill
```

접속:

```text
로컬 host: http://localhost:8086
Tailscale/원격 후보: http://100.112.72.127:8086
```

주의:

- token은 `.env`에 있고 문서에 기록하지 않는다.
- v2 canonical 검증 기준 bucket은 `econ_market_v2_backfill`이다.
- 기존 v1 bucket `econ_market`은 v2 canonical truth로 사용하지 않는다.

검증된 InfluxDB 상태:

```text
econ_market_v2_backfill/daily_bars keys = 223071
econ_market_v2_backfill/economic_indicators keys = 27880
CSV vs InfluxDB missing/extra = 0
```

## Grafana

사용자 요청:

```text
현재 기기 port 3000 번 grafana 대시보드에도 연동
```

현재 문서화할 접속 후보:

```text
http://localhost:3000
http://100.112.72.127:3000
```

아직 하지 않은 일:

- Grafana datasource가 v2 bucket `econ_market_v2_backfill` 또는 live bucket `econ_market_v2_live`를 보도록 연결/검증.
- v2 stock/economy dashboard panel 생성 또는 v1 dashboard 복제/수정.
- dashboard에서 `daily_bars`, `economic_indicators` measurement를 조회해 실제 값이 보이는지 확인.

## v1 뉴스 데이터 수집

사용자 요청:

```text
v1의 뉴스 데이터 수집 방법도 그대로 가져오기
```

아직 하지 않은 일:

- 기존 `/home/raspi16/01_project/econ`에서 뉴스 collector, config, scheduler/Airflow/cron 연결 방식 조사.
- v1 뉴스 raw schema와 downstream 사용처 확인.
- v2 정책에 맞게 raw/canonical/quarantine/log 구조로 이식.
- API key 또는 `NAVER_CLIENT_ID`, `NAVER_CLIENT_SECRET` 등 `.env` 값 사용 방식 정리.
- 실패/stale/missing 뉴스도 canonical에 조용히 섞지 않도록 validator/collector 결과 non-zero 처리.

주의:

- v1 데이터 자체를 v2 canonical truth로 가져오면 안 된다.
- v1 코드는 참조하고, v2 raw는 새로 수집하는 방향이 맞다.

## 아직 하지 않은 일

- 첫 커밋 작성.
- Airflow `econ_v2_daily_all` schedule을 v1 패턴에 맞게 KST `0 8,16 * * *`로 변경.
- DAG timezone을 `Asia/Seoul`로 명시.
- Airflow Variables import 또는 UI 등록.
- Airflow에서 daily DAG를 실제 trigger해서 live bucket `econ_market_v2_live`까지 end-to-end 검증.
- Grafana port 3000 dashboard와 v2 InfluxDB bucket 연동.
- v1 뉴스 collector 이식.
- Airflow Docker image에서 `_PIP_ADDITIONAL_REQUIREMENTS` 대신 custom image로 바꾸는 production hardening.
- `.env` 안의 v1 관련 변수와 v2 변수 정리. 특히 `INFLUXDB_BUCKET=econ_market`는 혼동 가능성이 있다.
- Airflow 로그 bind mount 권한을 장기적으로 더 깔끔하게 처리. 지금은 `chmod -R a+rwX logs/airflow`로 해결했다.

## 다음 세션 권장 작업

1. 현재 상태 확인:

```bash
cd /home/raspi16/01_project/econ-data-pipeline-v2
git status --short --untracked-files=all
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli validate-config
docker compose -f docker-compose.airflow.yaml ps
docker compose -f docker-compose.airflow.yaml exec -T airflow-scheduler airflow dags list
docker compose -f docker-compose.airflow.yaml exec -T airflow-scheduler airflow dags list-import-errors
```

2. Airflow daily schedule 수정:

- `dags/econ_v2_daily_all.py`에 timezone `Asia/Seoul` 명시.
- `schedule_interval="0 8,16 * * *"`로 변경.
- Airflow 2.9 기준 `pendulum.timezone("Asia/Seoul")` 사용 검토.
- UI에서 next run이 KST 08:00/16:00 의도와 맞는지 확인.

3. Airflow 권한 안정화:

```bash
mkdir -p logs/airflow
chmod -R a+rwX logs/airflow
docker compose -f docker-compose.airflow.yaml restart airflow-scheduler airflow-webserver
```

4. v2 daily live 검증:

- `econ_v2_daily_all`을 unpause하기 전 `.env`, Airflow Variables, InfluxDB live bucket 확인.
- 가능하면 짧은 manual run 또는 CLI로 live bucket 샘플 검증 먼저 수행.
- `econ_market_v2_live` bucket 생성 및 CSV vs InfluxDB 검증.

5. Grafana 연동:

- `http://100.112.72.127:3000` 또는 `http://localhost:3000` 접속 확인.
- InfluxDB datasource URL, org, token, bucket 설정.
- bucket은 우선 `econ_market_v2_backfill`로 읽기 검증, 이후 live dashboard는 `econ_market_v2_live`로 분리.
- stock `daily_bars`와 economy `economic_indicators` panel을 만든다.

6. v1 뉴스 collector 이식:

- `/home/raspi16/01_project/econ`에서 뉴스 관련 파일/cron/Airflow/설정 탐색.
- v2 구조에 맞게 `collect-news`, `normalize-news`, `validate-news` 추가 여부 결정.
- `.env`의 Naver key 등 필요 키를 사용하되 값은 문서/로그에 노출하지 않는다.

7. 첫 커밋 준비:

- 산출물 제외 확인.
- `git status --short --untracked-files=all`에서 추적할 파일만 stage.
- `.env`, raw/canonical/quarantine/log 실제 산출물은 stage하지 않는다.

## 다음 세션 프롬프트

```text
이전 세션에서 `/home/raspi16/01_project/econ-data-pipeline-v2` v2 pipeline의 full backfill과 Airflow/Grafana 전 단계 검증을 진행했다.

먼저 `/home/raspi16/01_project/econ-data-pipeline-v2/docs/session_handoff_2026-04-14_1.md`를 읽고 현재 상태를 이어서 파악해라.

중요 정책:
- 기존 `/home/raspi16/01_project/econ`은 참조용이다.
- 기존 CSV/processed/InfluxDB `econ_market`은 v2 canonical 생성 입력이나 진실 기준으로 쓰지 마라.
- 실패/stale/missing을 canonical에 조용히 섞지 마라.
- economy raw에 `release_date` 또는 `reference_period` 컬럼이 없으면 빈 값으로 자동 보정하지 말고 명시적으로 실패시켜라.
- v2 backfill canonical은 이미 검증 후 `econ_market_v2_backfill`에 적재했고 CSV vs InfluxDB key 검증까지 통과했다.
- `econ_v2_backfill_all` DAG를 무심코 trigger하지 마라. 이미 full backfill이 끝났으므로 다시 돌 수 있다.

현재 검증 결과:
- stock canonical rows = 223071
- stock quarantine rows = 751
- economy canonical rows = 27880
- economy quarantine rows = 479
- `econ_market_v2_backfill` stock/economy CSV vs InfluxDB 검증 ok=true
- Airflow DAG 3개는 UI에 보이며 paused 상태다.

다음 작업:
1. `econ_v2_daily_all` 스케줄을 v1의 “아침 8시, 오후 4시 종가 확인/수집” 패턴에 맞춰 KST 기준 `0 8,16 * * *`로 수정하고 DAG timezone을 `Asia/Seoul`로 명시하라.
2. Airflow에서 next run 시간이 의도대로 보이는지 확인하라.
3. 현재 기기 port 3000 Grafana 대시보드에 v2 InfluxDB bucket을 연동하라.
4. InfluxDB 접속은 `.env`의 `INFLUXDB_URL=http://localhost:8086`, 원격 후보 `http://100.112.72.127:8086`를 기준으로 하되 token은 노출하지 마라.
5. v1의 뉴스 데이터 수집 방법을 `/home/raspi16/01_project/econ`에서 조사하고, v2 구조로 이식 계획/구현을 진행하라. v1 데이터 자체를 v2 canonical truth로 쓰지는 마라.
6. 변경 후 `validate-config`, Airflow DAG parse, 필요한 샘플 검증을 수행하라.
```
