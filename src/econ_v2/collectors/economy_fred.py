from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests

from econ_v2.config import COLLECTION_LOG_DIR, RAW_DIR, ensure_directories, load_economy_universe


FRED_URL = "https://api.stlouisfed.org/fred/series/observations"


def _safe_error(exc: Exception, *secrets: str | None) -> str:
    message = f"{type(exc).__name__}: {exc}"
    for secret in secrets:
        if secret:
            message = message.replace(secret, "<redacted>")
    return message


def collect_fred(
    *,
    start_date: str,
    end_date: str,
    indicator_ids: list[str] | None = None,
    raw_dir: Path = RAW_DIR / "economy",
    api_key: str | None = None,
) -> dict[str, Any]:
    ensure_directories()
    raw_dir.mkdir(parents=True, exist_ok=True)
    api_key = api_key or os.environ.get("FRED_API_KEY")
    if not api_key:
        raise RuntimeError("FRED_API_KEY is required for FRED collection")

    fetched_at = datetime.now(timezone.utc).isoformat()
    entries = load_economy_universe(source="FRED", indicator_ids=indicator_ids)
    events: list[dict[str, Any]] = []

    for entry in entries:
        series_id = entry.get("series_id", entry["indicator_id"])
        params = {
            "series_id": series_id,
            "api_key": api_key,
            "file_type": "json",
            "observation_start": start_date,
            "observation_end": end_date,
        }
        event = {
            "indicator_id": entry["indicator_id"],
            "series_id": series_id,
            "source": "FRED",
            "start_date": start_date,
            "end_date": end_date,
            "fetched_at": fetched_at,
        }
        try:
            response = requests.get(FRED_URL, params=params, timeout=60)
            response.raise_for_status()
            payload = response.json()
            observations = payload.get("observations", [])
            df = pd.DataFrame(observations)
            if df.empty:
                event.update({"status": "no_data", "rows": 0})
                events.append(event)
                continue
            df = df.rename(columns={"date": "observation_date"})
            df["indicator_id"] = entry["indicator_id"]
            df["indicator_name"] = entry["indicator_name"]
            df["source"] = entry["source"]
            df["country"] = entry["country"]
            df["frequency"] = entry["frequency"]
            df["unit"] = entry["unit"]
            df["release_date"] = ""
            df["reference_period"] = ""
            df["fetched_at"] = fetched_at
            output_path = raw_dir / f"fred_{series_id}_{start_date}_{end_date}.csv"
            df.to_csv(output_path, index=False)
            event.update({"status": "ok", "rows": int(len(df)), "path": str(output_path)})
        except Exception as exc:  # noqa: BLE001
            event.update({"status": "error", "rows": 0, "error": _safe_error(exc, api_key)})
        events.append(event)

    log_path = COLLECTION_LOG_DIR / f"economy_fred_{start_date}_{end_date}.jsonl"
    with log_path.open("a", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")

    return {
        "source": "FRED",
        "requested_indicators": len(entries),
        "successful_indicators": sum(1 for event in events if event["status"] == "ok"),
        "rows": sum(int(event.get("rows", 0)) for event in events),
        "log_path": str(log_path),
    }
