# Grafana v2 Flux Queries

작성일: 2026-04-14

Datasource: 기존 Grafana `influxdb` datasource 또는 별도 v2 InfluxDB datasource.

Bucket 후보:

- `econ_market_v2_backfill`
- `econ_market_v2_live`

InfluxDB URL:

- local: `http://localhost:8086`
- remote candidate: `http://100.112.72.127:8086`

Token은 Grafana secure field 또는 환경변수에서만 사용하고 문서에 기록하지 않는다.

## Stock Close

```flux
from(bucket: "${bucket}")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "daily_bars")
  |> filter(fn: (r) => r._field == "close")
  |> filter(fn: (r) => r.symbol == "^KS11" or r.symbol == "^GSPC" or r.symbol == "005930.KS" or r.symbol == "QQQ")
  |> aggregateWindow(every: v.windowPeriod, fn: last, createEmpty: false)
  |> yield(name: "close")
```

## Stock Latest Count

```flux
from(bucket: "${bucket}")
  |> range(start: -30d)
  |> filter(fn: (r) => r._measurement == "daily_bars")
  |> filter(fn: (r) => r._field == "close")
  |> group(columns: ["symbol"])
  |> last()
  |> group()
  |> count(column: "_value")
```

## Economy Indicators

```flux
from(bucket: "${bucket}")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "economic_indicators")
  |> filter(fn: (r) => r._field == "value")
  |> filter(fn: (r) => r.indicator_id == "DGS10" or r.indicator_id == "DEXKOUS" or r.indicator_id == "VIXCLS" or r.indicator_id == "ECOS:200Y102:10111:Q")
  |> aggregateWindow(every: v.windowPeriod, fn: last, createEmpty: false)
  |> yield(name: "value")
```

## Economy Latest Count

```flux
from(bucket: "${bucket}")
  |> range(start: -90d)
  |> filter(fn: (r) => r._measurement == "economic_indicators")
  |> filter(fn: (r) => r._field == "value")
  |> group(columns: ["indicator_id"])
  |> last()
  |> group()
  |> count(column: "_value")
```

## News Count

Naver Search API is latest-result oriented, so this panel is expected to populate from `econ_market_v2_live` after the daily news collector runs.

```flux
from(bucket: "${bucket}")
  |> range(start: v.timeRangeStart, stop: v.timeRangeStop)
  |> filter(fn: (r) => r._measurement == "news")
  |> filter(fn: (r) => r._field == "count")
  |> aggregateWindow(every: 1d, fn: sum, createEmpty: false)
  |> yield(name: "news_count")
```
