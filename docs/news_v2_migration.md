# v2 News Migration

작성일: 2026-04-14

## v1 Reference

v1 뉴스 수집은 `/home/raspi16/01_project/econ/01_scripts/01_data_collector.py`의 `collect_naver_news()`가 담당했다.

- API: `https://openapi.naver.com/v1/search/news.json`
- 인증: `NAVER_CLIENT_ID`, `NAVER_CLIENT_SECRET`
- 키워드: `/home/raspi16/01_project/econ/01_scripts/config.py`의 `NEWS_KEYWORDS = ["경제", "부동산", "반도체", "코스피"]`
- 요청: 키워드별 `display=5`, `sort=sim`
- 저장: `data/news/news.csv` append, InfluxDB measurement `news`
- 스케줄: v1 cron wrapper `/home/raspi16/01_project/econ/01_scripts/run_daily_collection.sh`, crontab 기준 `08:00`, `16:00`, `20:00`

Naver Search API는 날짜 범위 기반 historical backfill 용도로 쓰기 어렵고 최신 검색 결과 중심이다. 따라서 v2는 v1 CSV를 가져오지 않고 새 API 응답만 raw 입력으로 사용한다.

## v2 Implementation

v2 구현 파일:

- `config/universe_news.yaml`
- `src/econ_v2/collectors/news_naver.py`
- `src/econ_v2/normalizers/news_articles.py`
- `src/econ_v2/validators/news_quality.py`
- `src/econ_v2/loaders/influxdb.py`
- `dags/econ_v2_daily_all.py`

CLI:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli collect-news --display 5 --raw-dir data/raw/news/sample_api
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli normalize-news --raw-dir data/raw/news/sample_api
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli validate-news --coverage-mode present
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=src .venv/bin/python -m econ_v2.cli load-news --bucket econ_market_v2_live
```

Failure policy:

- `NAVER_CLIENT_ID` 또는 `NAVER_CLIENT_SECRET`이 없으면 명시적으로 실패한다.
- 키워드별 API 실패 또는 no-data는 canonical 행으로 만들지 않는다.
- raw schema가 깨지면 normalizer가 명시적으로 실패한다.
- `published_at`, `keyword_id`, `keyword`, `source`, `title`, `link`, `fetched_at` parse/null 실패와 duplicate key는 quarantine으로 분리한다.
- v1 CSV, v1 processed, 기존 `econ_market` bucket은 v2 canonical truth로 쓰지 않는다.
