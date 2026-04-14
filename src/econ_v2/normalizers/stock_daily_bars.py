from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd

from econ_v2.config import CANONICAL_DIR, QUARANTINE_DIR, RAW_DIR, ensure_directories
from econ_v2.schemas import STOCK_NUMERIC_COLUMNS, STOCK_REQUIRED_COLUMNS, write_canonical


def _read_raw_files(raw_dir: Path) -> list[pd.DataFrame]:
    frames: list[pd.DataFrame] = []
    for path in sorted(raw_dir.glob("*.csv")):
        df = pd.read_csv(path)
        if df.empty:
            continue
        df["raw_path"] = str(path)
        frames.append(df)
    return frames


def normalize_stock_daily_bars(
    *,
    raw_dir: Path = RAW_DIR / "stock",
    output_path: Path = CANONICAL_DIR / "stock" / "daily_bars.csv",
    quarantine_path: Path = QUARANTINE_DIR / "stock_daily_bars_invalid_rows.csv",
) -> dict[str, Any]:
    ensure_directories()
    frames = _read_raw_files(raw_dir)
    if not frames:
        empty = pd.DataFrame(columns=STOCK_REQUIRED_COLUMNS)
        write_canonical(empty, output_path)
        return {"input_files": 0, "rows": 0, "quarantined_rows": 0, "output_path": str(output_path)}

    df = pd.concat(frames, ignore_index=True)
    if "date" not in df.columns and "Date" in df.columns:
        df = df.rename(columns={"Date": "date"})

    df["trading_date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    for column in STOCK_NUMERIC_COLUMNS:
        df[column] = pd.to_numeric(df.get(column), errors="coerce")

    index_mask = df["asset_type"].eq("index")
    df.loc[index_mask & df["volume"].isna(), "volume"] = 0
    df["data_status"] = "final"

    required_non_numeric = [
        "trading_date",
        "symbol",
        "ticker",
        "name",
        "market",
        "exchange",
        "asset_type",
        "currency",
        "source",
        "interval",
        "fetched_at",
    ]
    quarantine_reasons = pd.Series("", index=df.index, dtype="object")

    def mark_quarantine(mask: pd.Series, reason: str) -> None:
        selected = mask.fillna(False)
        existing = quarantine_reasons.loc[selected]
        quarantine_reasons.loc[selected] = [
            f"{old}; {reason}" if old else reason for old in existing
        ]

    mark_quarantine(df[required_non_numeric].isna().any(axis=1), "required field parse/null failure")
    mark_quarantine(
        df[required_non_numeric].astype(str).eq("").any(axis=1),
        "required field empty failure",
    )
    mark_quarantine(
        df[["open", "high", "low", "close", "adj_close", "volume"]].isna().any(axis=1),
        "numeric field parse/null failure",
    )
    mark_quarantine(df["low"] > df["high"], "ohlc low greater than high")
    mark_quarantine(
        (df["open"] < df["low"]) | (df["open"] > df["high"]),
        "ohlc open outside low/high",
    )
    mark_quarantine(
        (df["close"] < df["low"]) | (df["close"] > df["high"]),
        "ohlc close outside low/high",
    )
    mark_quarantine(df["volume"] < 0, "negative volume")
    mark_quarantine((df["volume"] == 0) & ~index_mask, "zero volume only allowed for index")

    invalid_mask = quarantine_reasons.ne("")

    canonical = df.loc[~invalid_mask, STOCK_REQUIRED_COLUMNS].copy()
    quarantined = df.loc[invalid_mask].copy()
    if not quarantined.empty:
        quarantine_path.parent.mkdir(parents=True, exist_ok=True)
        quarantined["quarantine_reason"] = quarantine_reasons.loc[invalid_mask].values
        quarantined.to_csv(quarantine_path, index=False)

    canonical = canonical.sort_values(["symbol", "trading_date"]).reset_index(drop=True)
    write_canonical(canonical, output_path)
    return {
        "input_files": len(frames),
        "rows": int(len(canonical)),
        "quarantined_rows": int(len(quarantined)),
        "output_path": str(output_path),
        "quarantine_path": str(quarantine_path) if not quarantined.empty else None,
    }
