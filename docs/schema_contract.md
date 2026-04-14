# Schema Contract

## Stock Daily Bars

File:

- `data/canonical/stock/daily_bars.csv`
- `data/canonical/stock/daily_bars.parquet` when Parquet support is available

Key:

- `trading_date + symbol + source`

Columns:

```text
trading_date
symbol
ticker
name
market
exchange
asset_type
currency
open
high
low
close
adj_close
volume
source
interval
data_status
fetched_at
```

Meaning:

- `open/high/low/close` are unadjusted OHLC values.
- `adj_close` is the default for long-term return/performance panels.
- `close` is the default for price panels.
- `asset_type=index` may have `volume=0`; other asset types may not.

Validation:

- required columns exist
- unique `trading_date + symbol + source`
- parseable dates
- numeric OHLCV and `adj_close`
- `low <= high`
- `low <= open <= high`
- `low <= close <= high`
- `volume >= 0`
- `adj_close` not null
- symbol coverage matches `config/universe_stock.yaml`

## Economy Indicators

File:

- `data/canonical/economy/economic_indicators.csv`
- `data/canonical/economy/economic_indicators.parquet` when Parquet support is available

Key:

- `observation_date + indicator_id + source`

Columns:

```text
observation_date
indicator_id
indicator_name
source
country
frequency
unit
value
release_date
reference_period
data_status
fetched_at
```

Validation:

- required columns exist
- unique `observation_date + indicator_id + source`
- `value` numeric and not null
- `source`, `unit`, `frequency` not null
- large frequency/date interval mismatches are warnings
- indicator coverage matches `config/universe_economy.yaml`

## News Articles

File:

- `data/canonical/news/news_articles.csv`
- `data/canonical/news/news_articles.parquet` when Parquet support is available

Key:

- `published_at + keyword_id + link + source`

Columns:

```text
published_at
keyword_id
keyword
source
title
link
originallink
description
data_status
fetched_at
```

Validation:

- required columns exist
- unique `published_at + keyword_id + link + source`
- `published_at` is parseable
- `published_at`, `keyword_id`, `keyword`, `source`, `title`, `link`, `fetched_at` are not null or empty
- `data_status` is `final`
- keyword coverage matches `config/universe_news.yaml`
