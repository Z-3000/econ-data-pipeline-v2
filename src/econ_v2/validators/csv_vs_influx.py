from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from econ_v2.config import CANONICAL_DIR, DQ_LOG_DIR, get_influx_settings, write_json


def _query_api():
    try:
        from influxdb_client import InfluxDBClient
    except ImportError as exc:  # pragma: no cover - environment dependent
        raise RuntimeError("influxdb-client is required for CSV vs InfluxDB validation") from exc
    settings = get_influx_settings()
    if not settings.token:
        raise RuntimeError("INFLUXDB_TOKEN is required")
    client = InfluxDBClient(url=settings.url, token=settings.token, org=settings.org)
    return client, settings


def _data_frame(result: Any) -> pd.DataFrame:
    if isinstance(result, list):
        frames = [frame for frame in result if isinstance(frame, pd.DataFrame) and not frame.empty]
        if not frames:
            return pd.DataFrame()
        return pd.concat(frames, ignore_index=True)
    if isinstance(result, pd.DataFrame):
        return result
    return pd.DataFrame()


def _date_bounds(df: pd.DataFrame, date_column: str) -> tuple[str, str]:
    parsed = pd.to_datetime(df[date_column], errors="coerce").dropna()
    if parsed.empty:
        return "2010-01-01T00:00:00Z", datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    start = parsed.min().strftime("%Y-%m-%dT00:00:00Z")
    stop = (parsed.max() + pd.Timedelta(days=1)).strftime("%Y-%m-%dT00:00:00Z")
    return start, stop


def validate_stock_csv_vs_influx(
    *,
    csv_path: Path = CANONICAL_DIR / "stock" / "daily_bars.csv",
    bucket: str,
    output_path: Path | None = None,
) -> dict[str, Any]:
    df = pd.read_csv(csv_path)
    start, stop = _date_bounds(df, "trading_date")
    csv_keys = {
        (str(row.trading_date), str(row.symbol), str(row.source))
        for row in df[["trading_date", "symbol", "source"]].itertuples(index=False)
    }
    flux = f'''
from(bucket: "{bucket}")
  |> range(start: time(v: "{start}"), stop: time(v: "{stop}"))
  |> filter(fn: (r) => r._measurement == "daily_bars" and r._field == "close")
  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> keep(columns: ["_time", "symbol", "source"])
'''
    client, settings = _query_api()
    with client:
        result = _data_frame(client.query_api().query_data_frame(flux, org=settings.org))
    influx_keys = set()
    if not result.empty:
        result["date"] = pd.to_datetime(result["_time"], errors="coerce").dt.strftime("%Y-%m-%d")
        influx_keys = {
            (str(date), str(symbol), str(source))
            for date, symbol, source in result[["date", "symbol", "source"]].dropna().itertuples(index=False, name=None)
        }

    report = {
        "dataset": "stock_daily_bars",
        "bucket": bucket,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "csv_key_count": len(csv_keys),
        "influx_key_count": len(influx_keys),
        "csv_vs_influx_missing": sorted(csv_keys - influx_keys),
        "csv_vs_influx_extra": sorted(influx_keys - csv_keys),
    }
    report["ok"] = not report["csv_vs_influx_missing"] and not report["csv_vs_influx_extra"]
    _write_report(report, output_path, "csv_vs_influx_stock")
    return report


def validate_economy_csv_vs_influx(
    *,
    csv_path: Path = CANONICAL_DIR / "economy" / "economic_indicators.csv",
    bucket: str,
    output_path: Path | None = None,
) -> dict[str, Any]:
    df = pd.read_csv(csv_path)
    start, stop = _date_bounds(df, "observation_date")
    csv_keys = {
        (str(row.observation_date), str(row.indicator_id), str(row.source))
        for row in df[["observation_date", "indicator_id", "source"]].itertuples(index=False)
    }
    flux = f'''
from(bucket: "{bucket}")
  |> range(start: time(v: "{start}"), stop: time(v: "{stop}"))
  |> filter(fn: (r) => r._measurement == "economic_indicators" and r._field == "value")
  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> keep(columns: ["_time", "indicator_id", "source"])
'''
    client, settings = _query_api()
    with client:
        result = _data_frame(client.query_api().query_data_frame(flux, org=settings.org))
    influx_keys = set()
    if not result.empty:
        result["date"] = pd.to_datetime(result["_time"], errors="coerce").dt.strftime("%Y-%m-%d")
        influx_keys = {
            (str(date), str(indicator_id), str(source))
            for date, indicator_id, source in result[["date", "indicator_id", "source"]].dropna().itertuples(index=False, name=None)
        }

    report = {
        "dataset": "economic_indicators",
        "bucket": bucket,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "csv_key_count": len(csv_keys),
        "influx_key_count": len(influx_keys),
        "csv_vs_influx_missing": sorted(csv_keys - influx_keys),
        "csv_vs_influx_extra": sorted(influx_keys - csv_keys),
    }
    report["ok"] = not report["csv_vs_influx_missing"] and not report["csv_vs_influx_extra"]
    _write_report(report, output_path, "csv_vs_influx_economy")
    return report


def _write_report(report: dict[str, Any], output_path: Path | None, prefix: str) -> None:
    if output_path is None:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        output_path = DQ_LOG_DIR / f"{prefix}_{stamp}.json"
    write_json(output_path, report)
