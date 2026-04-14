from __future__ import annotations

import os
from datetime import timezone
from pathlib import Path
from typing import Any, Iterable

import pandas as pd

from econ_v2.config import CANONICAL_DIR, get_influx_settings
from econ_v2.schemas import DATA_STATUS_CODE


def _require_client():
    try:
        from influxdb_client import InfluxDBClient, Point, WritePrecision
        from influxdb_client.client.write_api import SYNCHRONOUS
    except ImportError as exc:  # pragma: no cover - environment dependent
        raise RuntimeError("influxdb-client is required for InfluxDB loading") from exc
    return InfluxDBClient, Point, WritePrecision, SYNCHRONOUS


def _client():
    InfluxDBClient, _, _, _ = _require_client()
    settings = get_influx_settings()
    if not settings.token:
        raise RuntimeError("INFLUXDB_TOKEN is required")
    timeout_ms = int(os.environ.get("INFLUXDB_TIMEOUT_MS", "120000"))
    return InfluxDBClient(url=settings.url, token=settings.token, org=settings.org, timeout=timeout_ms), settings


def _chunks(items: list[Any], size: int) -> Iterable[list[Any]]:
    for start in range(0, len(items), size):
        yield items[start : start + size]


def _utc_midnight(value: object):
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize(timezone.utc)
    else:
        timestamp = timestamp.tz_convert(timezone.utc)
    return timestamp.to_pydatetime()


def _utc_timestamp(value: object):
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize(timezone.utc)
    else:
        timestamp = timestamp.tz_convert(timezone.utc)
    return timestamp.to_pydatetime()


def create_or_check_bucket(bucket: str) -> dict[str, Any]:
    client, settings = _client()
    with client:
        buckets_api = client.buckets_api()
        existing = buckets_api.find_bucket_by_name(bucket)
        if existing is None:
            existing = buckets_api.create_bucket(bucket_name=bucket, org=settings.org)
            created = True
        else:
            created = False
    return {"bucket": bucket, "created": created, "id": getattr(existing, "id", None)}


def load_stock_to_influx(
    *,
    csv_path: Path = CANONICAL_DIR / "stock" / "daily_bars.csv",
    bucket: str,
    batch_size: int = 5000,
) -> dict[str, Any]:
    _, Point, WritePrecision, SYNCHRONOUS = _require_client()
    if not csv_path.exists():
        raise FileNotFoundError(csv_path)
    df = pd.read_csv(csv_path)
    points = []
    for row in df.to_dict(orient="records"):
        point = (
            Point("daily_bars")
            .tag("symbol", str(row["symbol"]))
            .tag("name", str(row["name"]))
            .tag("market", str(row["market"]))
            .tag("exchange", str(row["exchange"]))
            .tag("asset_type", str(row["asset_type"]))
            .tag("currency", str(row["currency"]))
            .tag("source", str(row["source"]))
            .tag("interval", str(row["interval"]))
            .field("open", float(row["open"]))
            .field("high", float(row["high"]))
            .field("low", float(row["low"]))
            .field("close", float(row["close"]))
            .field("adj_close", float(row["adj_close"]))
            .field("volume", int(float(row["volume"])))
            .field("data_status_code", int(DATA_STATUS_CODE.get(str(row["data_status"]), 0)))
            .time(_utc_midnight(row["trading_date"]), WritePrecision.S)
        )
        points.append(point)

    client, settings = _client()
    with client:
        write_api = client.write_api(write_options=SYNCHRONOUS)
        for chunk in _chunks(points, batch_size):
            write_api.write(bucket=bucket, org=settings.org, record=chunk)
    return {"dataset": "stock_daily_bars", "bucket": bucket, "rows": int(len(points))}


def load_economy_to_influx(
    *,
    csv_path: Path = CANONICAL_DIR / "economy" / "economic_indicators.csv",
    bucket: str,
    batch_size: int = 5000,
) -> dict[str, Any]:
    _, Point, WritePrecision, SYNCHRONOUS = _require_client()
    if not csv_path.exists():
        raise FileNotFoundError(csv_path)
    df = pd.read_csv(csv_path)
    points = []
    for row in df.to_dict(orient="records"):
        point = (
            Point("economic_indicators")
            .tag("indicator_id", str(row["indicator_id"]))
            .tag("indicator_name", str(row["indicator_name"]))
            .tag("source", str(row["source"]))
            .tag("country", str(row["country"]))
            .tag("frequency", str(row["frequency"]))
            .tag("unit", str(row["unit"]))
            .field("value", float(row["value"]))
            .field("data_status_code", int(DATA_STATUS_CODE.get(str(row["data_status"]), 0)))
            .time(_utc_midnight(row["observation_date"]), WritePrecision.S)
        )
        points.append(point)

    client, settings = _client()
    with client:
        write_api = client.write_api(write_options=SYNCHRONOUS)
        for chunk in _chunks(points, batch_size):
            write_api.write(bucket=bucket, org=settings.org, record=chunk)
    return {"dataset": "economic_indicators", "bucket": bucket, "rows": int(len(points))}


def load_news_to_influx(
    *,
    csv_path: Path = CANONICAL_DIR / "news" / "news_articles.csv",
    bucket: str,
    batch_size: int = 5000,
) -> dict[str, Any]:
    _, Point, WritePrecision, SYNCHRONOUS = _require_client()
    if not csv_path.exists():
        raise FileNotFoundError(csv_path)
    df = pd.read_csv(csv_path)
    points = []
    for row in df.to_dict(orient="records"):
        point = (
            Point("news")
            .tag("keyword_id", str(row["keyword_id"]))
            .tag("keyword", str(row["keyword"]))
            .tag("source", str(row["source"]))
            .field("title", str(row["title"])[:500])
            .field("description", str(row["description"])[:1000])
            .field("link", str(row["link"])[:1000])
            .field("originallink", str(row["originallink"])[:1000])
            .field("count", 1)
            .field("data_status_code", int(DATA_STATUS_CODE.get(str(row["data_status"]), 0)))
            .time(_utc_timestamp(row["published_at"]), WritePrecision.S)
        )
        points.append(point)

    client, settings = _client()
    with client:
        write_api = client.write_api(write_options=SYNCHRONOUS)
        for chunk in _chunks(points, batch_size):
            write_api.write(bucket=bucket, org=settings.org, record=chunk)
    return {"dataset": "news_articles", "bucket": bucket, "rows": int(len(points))}
