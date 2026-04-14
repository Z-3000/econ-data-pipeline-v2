from __future__ import annotations

import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests

from econ_v2.config import COLLECTION_LOG_DIR, RAW_DIR, ensure_directories, load_news_universe


NAVER_NEWS_URL = "https://openapi.naver.com/v1/search/news.json"


def _safe_error(exc: Exception, *secrets: str | None) -> str:
    message = f"{type(exc).__name__}: {exc}"
    for secret in secrets:
        if secret:
            message = message.replace(secret, "<redacted>")
    return message


def _safe_filename(value: object) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(value).strip())
    return cleaned.strip("_") or "keyword"


def collect_naver_news(
    *,
    keywords: list[str] | None = None,
    raw_dir: Path = RAW_DIR / "news",
    display: int | None = None,
    sort: str | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
) -> dict[str, Any]:
    ensure_directories()
    raw_dir.mkdir(parents=True, exist_ok=True)
    client_id = client_id or os.environ.get("NAVER_CLIENT_ID")
    client_secret = client_secret or os.environ.get("NAVER_CLIENT_SECRET")
    if not client_id or not client_secret:
        raise RuntimeError("NAVER_CLIENT_ID and NAVER_CLIENT_SECRET are required for Naver news collection")

    fetched_at = datetime.now(timezone.utc).isoformat()
    fetched_stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    entries = load_news_universe(keywords=keywords)
    events: list[dict[str, Any]] = []
    headers = {
        "X-Naver-Client-Id": client_id,
        "X-Naver-Client-Secret": client_secret,
    }

    for entry in entries:
        keyword = str(entry["keyword"])
        keyword_id = str(entry.get("keyword_id", keyword))
        query_display = int(display or entry.get("display", 5))
        query_sort = str(sort or entry.get("sort", "sim"))
        params = {
            "query": keyword,
            "display": max(1, min(query_display, 100)),
            "sort": query_sort,
        }
        event = {
            "keyword_id": keyword_id,
            "keyword": keyword,
            "source": entry.get("source", "NAVER"),
            "display": params["display"],
            "sort": query_sort,
            "fetched_at": fetched_at,
        }
        try:
            response = requests.get(NAVER_NEWS_URL, headers=headers, params=params, timeout=30)
            response.raise_for_status()
            items = response.json().get("items", [])
            if not items:
                event.update({"status": "no_data", "rows": 0})
                events.append(event)
                continue

            df = pd.DataFrame(items)
            df["keyword_id"] = keyword_id
            df["keyword"] = keyword
            df["source"] = entry.get("source", "NAVER")
            df["query_display"] = params["display"]
            df["query_sort"] = query_sort
            df["fetched_at"] = fetched_at
            output_path = raw_dir / f"naver_news_{_safe_filename(keyword_id)}_{fetched_stamp}.csv"
            df.to_csv(output_path, index=False)
            event.update({"status": "ok", "rows": int(len(df)), "path": str(output_path)})
        except Exception as exc:  # noqa: BLE001
            event.update({"status": "error", "rows": 0, "error": _safe_error(exc, client_id, client_secret)})
        events.append(event)

    log_path = COLLECTION_LOG_DIR / f"news_naver_{fetched_stamp}.jsonl"
    with log_path.open("a", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")

    return {
        "source": "NAVER",
        "requested_keywords": len(entries),
        "successful_keywords": sum(1 for event in events if event["status"] == "ok"),
        "rows": sum(int(event.get("rows", 0)) for event in events),
        "log_path": str(log_path),
    }
