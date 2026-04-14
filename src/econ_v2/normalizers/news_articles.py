from __future__ import annotations

import html
import re
from pathlib import Path
from typing import Any

import pandas as pd

from econ_v2.config import CANONICAL_DIR, QUARANTINE_DIR, RAW_DIR, ensure_directories
from econ_v2.schemas import NEWS_KEY_COLUMNS, NEWS_REQUIRED_COLUMNS, write_canonical


def _read_raw_files(raw_dir: Path) -> list[pd.DataFrame]:
    frames: list[pd.DataFrame] = []
    for path in sorted(raw_dir.glob("*.csv")):
        df = pd.read_csv(path)
        if df.empty:
            continue
        df["raw_path"] = str(path)
        frames.append(df)
    return frames


def _clean_html(value: object) -> str:
    if pd.isna(value):
        return ""
    text = html.unescape(str(value))
    return re.sub(r"<[^>]+>", "", text).strip()


def normalize_news_articles(
    *,
    raw_dir: Path = RAW_DIR / "news",
    output_path: Path = CANONICAL_DIR / "news" / "news_articles.csv",
    quarantine_path: Path = QUARANTINE_DIR / "news_articles_invalid_rows.csv",
) -> dict[str, Any]:
    ensure_directories()
    frames = _read_raw_files(raw_dir)
    if not frames:
        empty = pd.DataFrame(columns=NEWS_REQUIRED_COLUMNS)
        write_canonical(empty, output_path)
        return {"input_files": 0, "rows": 0, "quarantined_rows": 0, "output_path": str(output_path)}

    df = pd.concat(frames, ignore_index=True)
    raw_required_columns = [
        "keyword_id",
        "keyword",
        "source",
        "title",
        "originallink",
        "link",
        "description",
        "pubDate",
        "fetched_at",
    ]
    missing_raw_columns = [column for column in raw_required_columns if column not in df.columns]
    if missing_raw_columns:
        raise ValueError(f"News raw files are missing required columns: {missing_raw_columns}")

    parsed_dates = pd.to_datetime(df["pubDate"], errors="coerce", utc=True)
    df["published_at"] = parsed_dates.dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    df["title"] = [_clean_html(value) for value in df["title"]]
    df["description"] = [_clean_html(value) for value in df["description"]]
    df["link"] = df["link"].fillna("").astype(str).str.strip()
    df["originallink"] = df["originallink"].fillna("").astype(str).str.strip()
    df["keyword_id"] = df["keyword_id"].fillna("").astype(str).str.strip()
    df["keyword"] = df["keyword"].fillna("").astype(str).str.strip()
    df["source"] = df["source"].fillna("").astype(str).str.strip()
    df["fetched_at"] = df["fetched_at"].fillna("").astype(str).str.strip()
    df["data_status"] = "final"

    required_non_empty = ["published_at", "keyword_id", "keyword", "source", "title", "link", "fetched_at"]
    invalid_mask = parsed_dates.isna()
    invalid_mask |= df[required_non_empty].isna().any(axis=1)
    invalid_mask |= df[required_non_empty].astype(str).eq("").any(axis=1)

    duplicate_mask = pd.Series(False, index=df.index)
    valid_index = df.index[~invalid_mask]
    duplicate_mask.loc[valid_index] = df.loc[valid_index].duplicated(NEWS_KEY_COLUMNS, keep="first")

    canonical = df.loc[~invalid_mask & ~duplicate_mask, NEWS_REQUIRED_COLUMNS].copy()
    quarantined = df.loc[invalid_mask | duplicate_mask].copy()
    if not quarantined.empty:
        quarantine_path.parent.mkdir(parents=True, exist_ok=True)
        quarantined["quarantine_reason"] = "required field parse/null failure"
        quarantined.loc[duplicate_mask.loc[quarantined.index], "quarantine_reason"] = "duplicate key"
        quarantined.to_csv(quarantine_path, index=False)

    canonical = canonical.sort_values(["keyword_id", "published_at", "link"]).reset_index(drop=True)
    write_canonical(canonical, output_path)
    return {
        "input_files": len(frames),
        "rows": int(len(canonical)),
        "quarantined_rows": int(len(quarantined)),
        "output_path": str(output_path),
        "quarantine_path": str(quarantine_path) if not quarantined.empty else None,
    }
