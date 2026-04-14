from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - optional during Airflow parsing
    load_dotenv = None


ROOT_DIR = Path(
    os.environ.get("ECON_V2_ROOT", Path(__file__).resolve().parents[2])
).resolve()

if load_dotenv is not None:
    load_dotenv(ROOT_DIR / ".env")


CONFIG_DIR = ROOT_DIR / "config"
DATA_DIR = ROOT_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
CANONICAL_DIR = DATA_DIR / "canonical"
QUARANTINE_DIR = DATA_DIR / "quarantine"
LOG_DIR = ROOT_DIR / "logs"
DQ_LOG_DIR = LOG_DIR / "dq"
COLLECTION_LOG_DIR = LOG_DIR / "collection"

STOCK_UNIVERSE_PATH = CONFIG_DIR / "universe_stock.yaml"
ECONOMY_UNIVERSE_PATH = CONFIG_DIR / "universe_economy.yaml"
NEWS_UNIVERSE_PATH = CONFIG_DIR / "universe_news.yaml"


@dataclass(frozen=True)
class InfluxSettings:
    url: str
    org: str
    token: str | None


def ensure_directories() -> None:
    for path in [
        RAW_DIR / "stock",
        RAW_DIR / "economy",
        RAW_DIR / "news",
        CANONICAL_DIR / "stock",
        CANONICAL_DIR / "economy",
        CANONICAL_DIR / "news",
        QUARANTINE_DIR,
        DQ_LOG_DIR,
        COLLECTION_LOG_DIR,
    ]:
        path.mkdir(parents=True, exist_ok=True)


def load_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        data = yaml.safe_load(handle) or {}
    if not isinstance(data, dict):
        raise ValueError(f"Expected YAML mapping at {path}")
    return data


def load_stock_universe(
    *,
    active_only: bool = True,
    market: str | None = None,
    symbols: list[str] | None = None,
    path: Path = STOCK_UNIVERSE_PATH,
) -> list[dict[str, Any]]:
    data = load_yaml(path)
    default_source = data.get("default_source", "yfinance")
    default_interval = data.get("default_interval", "1d")
    wanted = set(symbols or [])
    market_upper = market.upper() if market else None
    entries: list[dict[str, Any]] = []

    for item in data.get("symbols", []):
        if active_only and item.get("status", "active") != "active":
            continue
        if market_upper and str(item.get("market", "")).upper() != market_upper:
            continue
        if wanted and item.get("symbol") not in wanted and item.get("ticker") not in wanted:
            continue
        row = dict(item)
        row.setdefault("source", default_source)
        row.setdefault("interval", default_interval)
        entries.append(row)

    return entries


def load_economy_universe(
    *,
    active_only: bool = True,
    source: str | None = None,
    indicator_ids: list[str] | None = None,
    path: Path = ECONOMY_UNIVERSE_PATH,
) -> list[dict[str, Any]]:
    data = load_yaml(path)
    wanted = set(indicator_ids or [])
    source_upper = source.upper() if source else None
    entries: list[dict[str, Any]] = []

    for item in data.get("indicators", []):
        if active_only and item.get("status", "active") != "active":
            continue
        item_source = str(item.get("source", ""))
        if source_upper and item_source.upper() != source_upper:
            continue
        if wanted and item.get("indicator_id") not in wanted and item.get("series_id") not in wanted and item.get("ticker") not in wanted:
            continue
        entries.append(dict(item))

    return entries


def load_news_universe(
    *,
    active_only: bool = True,
    keywords: list[str] | None = None,
    path: Path = NEWS_UNIVERSE_PATH,
) -> list[dict[str, Any]]:
    data = load_yaml(path)
    wanted = set(keywords or [])
    default_source = data.get("default_source", "NAVER")
    default_display = int(data.get("default_display", 5))
    default_sort = data.get("default_sort", "sim")
    entries: list[dict[str, Any]] = []

    for item in data.get("keywords", []):
        if isinstance(item, str):
            row = {"keyword": item}
        else:
            row = dict(item)
        if active_only and row.get("status", "active") != "active":
            continue
        if wanted and row.get("keyword") not in wanted and row.get("keyword_id") not in wanted:
            continue
        row.setdefault("keyword_id", row["keyword"])
        row.setdefault("source", default_source)
        row.setdefault("display", default_display)
        row.setdefault("sort", default_sort)
        entries.append(row)

    return entries


def get_influx_settings() -> InfluxSettings:
    return InfluxSettings(
        url=os.environ.get("INFLUXDB_URL", "http://localhost:8086"),
        org=os.environ.get("INFLUXDB_ORG", "my-org"),
        token=os.environ.get("INFLUXDB_TOKEN"),
    )


def get_bucket(default: str = "backfill") -> str:
    if default == "live":
        return os.environ.get("ECON_V2_LIVE_BUCKET", "econ_market_v2_live")
    return os.environ.get("ECON_V2_BACKFILL_BUCKET", "econ_market_v2_backfill")


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.write("\n")


def config_summary() -> dict[str, Any]:
    active_stock = load_stock_universe(active_only=True)
    inactive_stock = load_stock_universe(active_only=False)
    active_economy = load_economy_universe(active_only=True)
    active_news = load_news_universe(active_only=True)
    return {
        "root_dir": str(ROOT_DIR),
        "stock_active_count": len(active_stock),
        "stock_total_count": len(inactive_stock),
        "economy_active_count": len(active_economy),
        "news_active_count": len(active_news),
        "stock_markets": sorted({row["market"] for row in active_stock}),
        "economy_sources": sorted({row["source"] for row in active_economy}),
        "news_sources": sorted({row["source"] for row in active_news}),
    }
