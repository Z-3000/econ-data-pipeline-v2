# Grafana Dashboard and Portfolio Improvement Plan

작성일: 2026-04-14

## 목표

현재 v2 dashboard는 “연동 확인용”에 가깝다. 데이터 분석 포트폴리오용으로 만들려면 아래 수준까지 끌어올리는 것이 좋다.

- 데이터 lineage가 명확하다.
- 패널이 단순 시계열 나열이 아니라 분석 질문에 답한다.
- 이상치/누락/지연 수집이 눈에 띈다.
- v2가 v1보다 왜 더 신뢰 가능한지 설명할 수 있다.
- 코드를 읽는 사람이 collector, normalizer, validator, loader, Airflow, Grafana의 역할을 빠르게 이해할 수 있다.

## Grafana 개선 방향

### 1. Dashboard 구조

권장 dashboard title:

```text
Econ v2 Market and Macro Observatory
```

권장 row 구성:

```text
1. Pipeline Health
2. Market Overview
3. Macro Overview
4. Cross-Asset Signals
5. News Attention
6. Data Quality
```

### 2. Pipeline Health

목적:

- 수집이 제때 돌았는지
- live bucket이 최신인지
- key count가 기대와 크게 벗어나지 않는지 확인

패널 후보:

- Latest stock timestamp by market
- Latest economy timestamp by source
- Latest news timestamp by keyword
- `daily_bars` latest symbol count
- `economic_indicators` latest indicator count
- `news` last 24h count

포트폴리오 설명 포인트:

- 단순 시각화가 아니라 운영 모니터링까지 포함했다.
- stale/missing을 canonical에 섞지 않고 validator/quarantine으로 분리한다.

### 3. Market Overview

목적:

- 주요 시장의 상대 성과와 변동성을 한 화면에 보여준다.

패널 후보:

- KOSPI, KOSDAQ, S&P500, NASDAQ normalized to 100
- QQQ, SPY, TQQQ, SQQQ normalized to 100
- KR large caps normalized to 100
- Latest close stat cards
- Rolling 20-day return
- Rolling 20-day volatility

쿼리 방향:

- InfluxDB에서는 raw close를 조회
- 복잡한 return/volatility는 Flux에서 가능하면 계산하되, 장기적으로 v2 derived metrics table을 따로 만드는 편이 낫다.

### 4. Macro Overview

목적:

- 금리, 환율, 물가, 성장률의 움직임을 시장과 같이 볼 수 있게 한다.

패널 후보:

- DGS10, DFF
- DEXKOUS
- VIXCLS
- CPIAUCSL, 한국 CPI
- 미국 GDP, 한국 GDP 성장률
- WTI, Gold

시각화 원칙:

- 단위가 다른 series는 한 패널에 과도하게 섞지 않는다.
- 금리/환율/원자재처럼 의미가 다른 지표는 row를 분리하거나 right axis를 제한적으로 사용한다.
- 비교가 목적이면 normalized view, 실제 수준이 목적이면 absolute view를 분리한다.

### 5. Cross-Asset Signals

목적:

- “분석 포트폴리오”로 보이려면 단순 데이터 적재보다 한 단계 높은 해석 layer가 필요하다.

패널 후보:

- S&P500 vs 10Y yield
- KOSPI vs USD/KRW
- Gold vs real/nominal rate proxy
- VIX vs QQQ drawdown
- WTI vs inflation proxy

추가 구현 후보:

- `src/econ_v2/features/` 또는 `src/econ_v2/analytics/` 패키지 추가
- daily derived metrics canonical:
  - returns
  - rolling volatility
  - drawdown
  - z-score
  - correlation windows
- InfluxDB measurement:
  - `market_features`
  - `macro_features`
  - `cross_asset_signals`

### 6. News Attention

목적:

- Naver 뉴스 검색량을 “시장 관심도” proxy로 사용한다.

패널 후보:

- keyword별 daily news count
- 최근 기사 title table
- keyword별 count share
- market movement vs same-day news count

주의:

- Naver Search API는 날짜 범위 backfill에 적합하지 않고 최신 검색 결과 중심이다.
- 포트폴리오 설명에서는 “뉴스 volume 자체가 정확한 전체 기사량이 아니라 키워드 검색 관심 proxy”라고 명시한다.

### 7. Data Quality

목적:

- v2의 강점인 검증/격리를 보여준다.

패널 후보:

- canonical rows by dataset
- quarantine rows by dataset
- validator pass/fail status
- duplicate count
- CSV vs InfluxDB missing/extra count
- last DQ report link 또는 stat

현재 gap:

- stock/economy CSV vs InfluxDB validator는 있다.
- news CSV vs InfluxDB validator는 아직 없다.

권장 다음 구현:

```text
src/econ_v2/validators/news_csv_vs_influx.py
CLI: validate-news-csv-vs-influx
```

## Dashboard 코드 검토 방법

### 1. Data Contract부터 읽기

먼저 읽을 파일:

- `docs/schema_contract.md`
- `config/universe_stock.yaml`
- `config/universe_economy.yaml`
- `config/universe_news.yaml`

확인할 것:

- key columns
- required columns
- source policy
- active universe 수
- canonical에 들어가면 안 되는 실패 상태

### 2. Collector 읽기

읽을 파일:

- `src/econ_v2/collectors/stock_yfinance.py`
- `src/econ_v2/collectors/economy_fred.py`
- `src/econ_v2/collectors/economy_ecos.py`
- `src/econ_v2/collectors/commodity_yfinance.py`
- `src/econ_v2/collectors/news_naver.py`

학습 포인트:

- source API의 응답 schema
- 실패 시 report/log 처리 방식
- API key redaction
- requested vs successful count가 CLI exit code에 어떻게 반영되는지

### 3. Normalizer 읽기

읽을 파일:

- `src/econ_v2/normalizers/stock_daily_bars.py`
- `src/econ_v2/normalizers/economy_indicators.py`
- `src/econ_v2/normalizers/news_articles.py`

학습 포인트:

- raw schema drift를 어떻게 실패시키는지
- canonical column 순서를 어디서 강제하는지
- quarantine reason이 어떻게 기록되는지
- parse/null/duplicate를 조용히 통과시키지 않는지

### 4. Validator 읽기

읽을 파일:

- `src/econ_v2/validators/stock_quality.py`
- `src/econ_v2/validators/economy_quality.py`
- `src/econ_v2/validators/news_quality.py`
- `src/econ_v2/validators/csv_vs_influx.py`

학습 포인트:

- dataset별 unique key
- OHLC 검증
- volume policy
- economy release/reference period policy
- coverage mode 차이: `all`, `present`, `none`
- CSV vs InfluxDB key comparison 방식

### 5. Loader 읽기

읽을 파일:

- `src/econ_v2/loaders/influxdb.py`

학습 포인트:

- measurement/tag/field 설계
- timestamp 변환
- batch size와 timeout
- token을 코드에 두지 않는 방식

### 6. Airflow DAG 읽기

읽을 파일:

- `dags/econ_v2_backfill_all.py`
- `dags/econ_v2_daily_all.py`
- `dags/econ_v2_news_daily.py`
- `dags/econ_v2_dq_report.py`

학습 포인트:

- backfill과 daily의 분리
- schedule과 timezone
- paused/unpaused 운영 정책
- task dependency graph
- manual trigger 시 위험한 DAG 구분

## 포트폴리오용 학습 산출물

권장 작성물:

1. `docs/portfolio_case_study.md`
2. `docs/data_quality_design.md`
3. `docs/grafana_dashboard_design.md`
4. `docs/airflow_operations.md` 보강

`portfolio_case_study.md` 구조:

```text
1. Problem
2. Data Sources
3. Architecture
4. Data Contracts
5. Quality Gates
6. Backfill Strategy
7. Live Scheduling
8. Dashboard and Monitoring
9. Failure Cases and Fixes
10. Next Improvements
```

핵심 메시지:

- “CSV를 그냥 합쳐서 대시보드에 올린 프로젝트”가 아니라,
- “source-of-truth, schema contract, quarantine, validator, Airflow, InfluxDB, Grafana까지 갖춘 data pipeline”임을 보여준다.

## 구현 우선순위

1. `econ_market_v2_live` 첫 자동 수집 결과 검증
2. news CSV vs InfluxDB validator 추가
3. Grafana dashboard에 Pipeline Health row 추가
4. normalized market performance panel 개선
5. derived metrics canonical 추가
6. portfolio case study 문서 작성
7. dashboard screenshot과 architecture diagram 정리

## 주의할 점

- v1 `econ_market` bucket은 dashboard 디자인 참고용이지 v2 truth가 아니다.
- dashboard에서 기존 datasource default bucket이 `econ_market`이어도 Flux query 안에서는 반드시 v2 bucket을 명시한다.
- Naver news는 historical truth로 과장하지 않는다.
- token/API key는 Grafana secure field나 `.env`에만 둔다.
- Airflow `is_paused=True`는 자동 실행 안 됨을 의미한다.
