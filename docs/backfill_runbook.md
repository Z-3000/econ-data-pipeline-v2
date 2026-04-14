# Backfill Runbook

## Guardrails

- Do not merge v1 CSV into v2 canonical files.
- Do not promote v1 processed CSV into v2.
- Do not use the existing `econ_market` bucket as v2 truth.
- Run a small sample period before the full backfill.
- Load InfluxDB only from canonical files after validation passes.

## Sample Stock Run

```bash
PYTHONPATH=src python -m econ_v2.cli validate-config
PYTHONPATH=src python -m econ_v2.cli collect-stock --symbols QQQ --start 2024-01-01 --end 2024-01-10 --raw-dir data/raw/stock/sample
PYTHONPATH=src python -m econ_v2.cli normalize-stock --raw-dir data/raw/stock/sample
PYTHONPATH=src python -m econ_v2.cli validate-stock --symbols QQQ
```

## Sample Economy Run

Commodity sample, no API key required beyond yfinance network access:

```bash
PYTHONPATH=src python -m econ_v2.cli collect-commodities --indicator-ids CL=F --start 2024-01-01 --end 2024-01-10 --raw-dir data/raw/economy/sample
PYTHONPATH=src python -m econ_v2.cli normalize-economy --raw-dir data/raw/economy/sample
PYTHONPATH=src python -m econ_v2.cli validate-economy --indicator-ids CL=F
```

FRED and ECOS sample runs require keys:

```bash
PYTHONPATH=src python -m econ_v2.cli collect-fred --indicator-ids DGS10 --start 2024-01-01 --end 2024-01-10 --raw-dir data/raw/economy/sample_fred
PYTHONPATH=src python -m econ_v2.cli collect-ecos --indicator-ids ECOS:901Y009:0:M --start 2024-01-01 --end 2024-03-31 --raw-dir data/raw/economy/sample_ecos
```

## Full Backfill

After sample DQ passes:

```bash
PYTHONPATH=src python -m econ_v2.cli collect-stock --market KR --start 2010-01-01 --end "$(date +%F)" --raw-dir data/raw/stock/backfill
PYTHONPATH=src python -m econ_v2.cli collect-stock --market US --start 2010-01-01 --end "$(date +%F)" --raw-dir data/raw/stock/backfill
PYTHONPATH=src python -m econ_v2.cli normalize-stock --raw-dir data/raw/stock/backfill
PYTHONPATH=src python -m econ_v2.cli validate-stock
```

Then collect and validate economy data:

```bash
PYTHONPATH=src python -m econ_v2.cli collect-fred --start 2010-01-01 --end "$(date +%F)" --raw-dir data/raw/economy/backfill
PYTHONPATH=src python -m econ_v2.cli collect-ecos --start 2010-01-01 --end "$(date +%F)" --raw-dir data/raw/economy/backfill
PYTHONPATH=src python -m econ_v2.cli collect-commodities --start 2010-01-01 --end "$(date +%F)" --raw-dir data/raw/economy/backfill
PYTHONPATH=src python -m econ_v2.cli normalize-economy --raw-dir data/raw/economy/backfill
PYTHONPATH=src python -m econ_v2.cli validate-economy
```

Load only after validation:

```bash
PYTHONPATH=src python -m econ_v2.cli create-bucket --bucket econ_market_v2_backfill
PYTHONPATH=src python -m econ_v2.cli load-stock --bucket econ_market_v2_backfill
PYTHONPATH=src python -m econ_v2.cli load-economy --bucket econ_market_v2_backfill
PYTHONPATH=src python -m econ_v2.cli validate-csv-vs-influx --bucket econ_market_v2_backfill
PYTHONPATH=src python -m econ_v2.cli dq-report --report-type backfill
```

