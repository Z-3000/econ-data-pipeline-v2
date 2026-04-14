from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from econ_v2.config import COLLECTION_LOG_DIR, RAW_DIR, ensure_directories, load_economy_universe


def _safe_name(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.=-]+", "_", value)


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


def collect_commodities(
    *,
    start_date: str,
    end_date: str,
    indicator_ids: list[str] | None = None,
    raw_dir: Path = RAW_DIR / "economy",
) -> dict[str, Any]:
    import yfinance as yf

    ensure_directories()
    raw_dir.mkdir(parents=True, exist_ok=True)
    fetched_at = datetime.now(timezone.utc).isoformat()
    entries = load_economy_universe(source="yfinance", indicator_ids=indicator_ids)
    events: list[dict[str, Any]] = []

    for entry in entries:
        ticker = str(entry.get("ticker", entry["indicator_id"]))
        event = {
            "indicator_id": entry["indicator_id"],
            "ticker": ticker,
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
                interval="1d",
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
            df = df.reset_index().rename(
                columns={
                    "Date": "observation_date",
                    "Close": "value",
                    "Open": "open",
                    "High": "high",
                    "Low": "low",
                    "Adj Close": "adj_close",
                    "Volume": "volume",
                }
            )
            df["indicator_id"] = entry["indicator_id"]
            df["indicator_name"] = entry["indicator_name"]
            df["source"] = entry["source"]
            df["country"] = entry["country"]
            df["frequency"] = entry["frequency"]
            df["unit"] = entry["unit"]
            df["release_date"] = ""
            df["reference_period"] = ""
            df["fetched_at"] = fetched_at
            output_path = raw_dir / f"commodity_{_safe_name(ticker)}_{start_date}_{end_date}.csv"
            df.to_csv(output_path, index=False)
            event.update({"status": "ok", "rows": int(len(df)), "path": str(output_path)})
        except Exception as exc:  # noqa: BLE001
            event.update({"status": "error", "rows": 0, "error": repr(exc)})
        events.append(event)

    log_path = COLLECTION_LOG_DIR / f"economy_commodity_{start_date}_{end_date}.jsonl"
    with log_path.open("a", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")

    return {
        "source": "yfinance",
        "requested_indicators": len(entries),
        "successful_indicators": sum(1 for event in events if event["status"] == "ok"),
        "rows": sum(int(event.get("rows", 0)) for event in events),
        "log_path": str(log_path),
    }

