from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests

from econ_v2.config import COLLECTION_LOG_DIR, RAW_DIR, ensure_directories, load_economy_universe


ECOS_BASE_URL = "https://ecos.bok.or.kr/api/StatisticSearch"


def _safe_error(exc: Exception, *secrets: str | None) -> str:
    message = f"{type(exc).__name__}: {exc}"
    for secret in secrets:
        if secret:
            message = message.replace(secret, "<redacted>")
    return message


def _ecos_period(value: str, cycle: str) -> str:
    if cycle == "D":
        return value.replace("-", "")
    if cycle == "M":
        return value[:7].replace("-", "")
    if cycle == "Q":
        month = int(value[5:7])
        quarter = ((month - 1) // 3) + 1
        return f"{value[:4]}Q{quarter}"
    if cycle == "A":
        return value[:4]
    return value.replace("-", "")


def _build_url(api_key: str, entry: dict[str, Any], start_date: str, end_date: str) -> str:
    cycle = entry.get("cycle", entry["frequency"])
    start = _ecos_period(start_date, cycle)
    end = _ecos_period(end_date, cycle)
    parts = [
        ECOS_BASE_URL,
        api_key,
        "json",
        "kr",
        "1",
        "100000",
        entry["stat_code"],
        cycle,
        start,
        end,
    ]
    item_code = str(entry.get("item_code", ""))
    if item_code:
        parts.append(item_code)
    return "/".join(parts)


def collect_ecos(
    *,
    start_date: str,
    end_date: str,
    indicator_ids: list[str] | None = None,
    raw_dir: Path = RAW_DIR / "economy",
    api_key: str | None = None,
) -> dict[str, Any]:
    ensure_directories()
    raw_dir.mkdir(parents=True, exist_ok=True)
    api_key = api_key or os.environ.get("ECOS_API_KEY") or os.environ.get("BOK_API_KEY")
    if not api_key:
        raise RuntimeError("ECOS_API_KEY or BOK_API_KEY is required for ECOS collection")

    fetched_at = datetime.now(timezone.utc).isoformat()
    entries = load_economy_universe(source="ECOS", indicator_ids=indicator_ids)
    events: list[dict[str, Any]] = []

    for entry in entries:
        event = {
            "indicator_id": entry["indicator_id"],
            "source": "ECOS",
            "start_date": start_date,
            "end_date": end_date,
            "fetched_at": fetched_at,
        }
        try:
            response = requests.get(_build_url(api_key, entry, start_date, end_date), timeout=60)
            response.raise_for_status()
            payload = response.json()
            if "RESULT" in payload and payload["RESULT"].get("CODE") not in {"INFO-000"}:
                raise RuntimeError(payload["RESULT"])
            rows = payload.get("StatisticSearch", {}).get("row", [])
            df = pd.DataFrame(rows)
            if df.empty:
                event.update({"status": "no_data", "rows": 0})
                events.append(event)
                continue
            df = df.rename(
                columns={
                    "TIME": "observation_date",
                    "DATA_VALUE": "value",
                    "UNIT_NAME": "unit_from_source",
                    "ITEM_NAME1": "item_name1",
                    "ITEM_NAME2": "item_name2",
                    "STAT_NAME": "stat_name",
                }
            )
            df["indicator_id"] = entry["indicator_id"]
            df["indicator_name"] = entry["indicator_name"]
            df["source"] = entry["source"]
            df["country"] = entry["country"]
            df["frequency"] = entry["frequency"]
            df["unit"] = entry["unit"]
            df["release_date"] = ""
            df["reference_period"] = df["observation_date"]
            df["fetched_at"] = fetched_at
            stat_code = entry["stat_code"]
            item_code = str(entry.get("item_code", "all")) or "all"
            cycle = entry.get("cycle", entry["frequency"])
            output_path = raw_dir / f"ecos_{stat_code}_{item_code}_{cycle}_{start_date}_{end_date}.csv"
            df.to_csv(output_path, index=False)
            event.update({"status": "ok", "rows": int(len(df)), "path": str(output_path)})
        except Exception as exc:  # noqa: BLE001
            event.update({"status": "error", "rows": 0, "error": _safe_error(exc, api_key)})
        events.append(event)

    log_path = COLLECTION_LOG_DIR / f"economy_ecos_{start_date}_{end_date}.jsonl"
    with log_path.open("a", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")

    return {
        "source": "ECOS",
        "requested_indicators": len(entries),
        "successful_indicators": sum(1 for event in events if event["status"] == "ok"),
        "rows": sum(int(event.get("rows", 0)) for event in events),
        "log_path": str(log_path),
    }
