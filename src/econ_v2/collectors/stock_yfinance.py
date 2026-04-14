from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from econ_v2.config import COLLECTION_LOG_DIR, RAW_DIR, ensure_directories, load_stock_universe


def _safe_name(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.=-]+", "_", value.replace("^", "index_"))


def _flatten_yfinance_frame(df: pd.DataFrame, ticker: str) -> pd.DataFrame:
    if isinstance(df.columns, pd.MultiIndex):
        try:
            if ticker in df.columns.get_level_values(-1):
                df = df.xs(ticker, axis=1, level=-1)
            else:
                df.columns = df.columns.get_level_values(0)
        except (KeyError, ValueError):
            df.columns = df.columns.get_level_values(0)
    return df


def _standardize_columns(df: pd.DataFrame) -> pd.DataFrame:
    mapping = {
        "Date": "date",
        "Open": "open",
        "High": "high",
        "Low": "low",
        "Close": "close",
        "Adj Close": "adj_close",
        "Volume": "volume",
    }
    df = df.rename(columns=mapping)
    return df


def collect_daily_bars(
    *,
    start_date: str,
    end_date: str,
    market: str | None = None,
    symbols: list[str] | None = None,
    raw_dir: Path = RAW_DIR / "stock",
) -> dict[str, Any]:
    import yfinance as yf

    ensure_directories()
    raw_dir.mkdir(parents=True, exist_ok=True)
    fetched_at = datetime.now(timezone.utc).isoformat()
    entries = load_stock_universe(active_only=True, market=market, symbols=symbols)
    events: list[dict[str, Any]] = []

    for entry in entries:
        symbol = str(entry["symbol"])
        ticker = str(entry.get("ticker", symbol))
        event = {
            "symbol": symbol,
            "ticker": ticker,
            "market": entry.get("market"),
            "source": "yfinance",
            "start_date": start_date,
            "end_date": end_date,
            "fetched_at": fetched_at,
        }
        try:
            df = yf.download(
                ticker,
                start=start_date,
                end=end_date,
                interval=entry.get("interval", "1d"),
                progress=False,
                auto_adjust=False,
                actions=False,
                threads=False,
            )
            if df is None or df.empty:
                event.update({"status": "no_data", "rows": 0})
                events.append(event)
                continue

            df = _flatten_yfinance_frame(df, ticker)
            df = df.reset_index()
            df = _standardize_columns(df)
            df["symbol"] = symbol
            df["ticker"] = ticker
            df["name"] = entry["name"]
            df["market"] = entry["market"]
            df["exchange"] = entry["exchange"]
            df["asset_type"] = entry["asset_type"]
            df["currency"] = entry["currency"]
            df["source"] = entry.get("source", "yfinance")
            df["interval"] = entry.get("interval", "1d")
            df["fetched_at"] = fetched_at

            output_path = raw_dir / f"{_safe_name(symbol)}_{start_date}_{end_date}.csv"
            df.to_csv(output_path, index=False)
            event.update({"status": "ok", "rows": int(len(df)), "path": str(output_path)})
        except Exception as exc:  # noqa: BLE001 - collection should continue per symbol
            event.update({"status": "error", "rows": 0, "error": repr(exc)})
        events.append(event)

    log_path = COLLECTION_LOG_DIR / f"stock_yfinance_{start_date}_{end_date}_{market or 'all'}.jsonl"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("a", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")

    return {
        "source": "yfinance",
        "market": market,
        "requested_symbols": len(entries),
        "successful_symbols": sum(1 for event in events if event["status"] == "ok"),
        "rows": sum(int(event.get("rows", 0)) for event in events),
        "log_path": str(log_path),
    }

