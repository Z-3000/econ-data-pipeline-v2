from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd

from econ_v2.config import CANONICAL_DIR, QUARANTINE_DIR, RAW_DIR, ensure_directories
from econ_v2.schemas import ECONOMY_REQUIRED_COLUMNS, write_canonical


def _read_raw_files(raw_dir: Path) -> list[pd.DataFrame]:
    frames: list[pd.DataFrame] = []
    for path in sorted(raw_dir.glob("*.csv")):
        df = pd.read_csv(path)
        if df.empty:
            continue
        df["raw_path"] = str(path)
        frames.append(df)
    return frames


def _observation_date(value: object, frequency: object) -> str | None:
    if pd.isna(value):
        return None
    raw = str(value).strip()
    freq = str(frequency).strip().upper()
    try:
        if freq == "Q" and "Q" in raw:
            year, quarter = raw.split("Q", 1)
            month = (int(quarter) - 1) * 3 + 1
            return f"{int(year):04d}-{month:02d}-01"
        if freq == "M" and len(raw) == 6 and raw.isdigit():
            return f"{raw[:4]}-{raw[4:6]}-01"
        if freq == "D" and len(raw) == 8 and raw.isdigit():
            return f"{raw[:4]}-{raw[4:6]}-{raw[6:8]}"
        if freq == "A" and len(raw) == 4 and raw.isdigit():
            return f"{raw}-01-01"
        parsed = pd.to_datetime(raw, errors="coerce")
        if pd.isna(parsed):
            return None
        return parsed.strftime("%Y-%m-%d")
    except (ValueError, TypeError):
        return None


def _reference_period(value: object, observation_date: str | None, frequency: object) -> str:
    if isinstance(value, str) and value.strip():
        return value.strip()
    if not observation_date:
        return ""
    freq = str(frequency).upper()
    if freq == "M":
        return observation_date[:7]
    if freq == "Q":
        month = int(observation_date[5:7])
        quarter = ((month - 1) // 3) + 1
        return f"{observation_date[:4]}Q{quarter}"
    if freq == "A":
        return observation_date[:4]
    return observation_date


def normalize_economy_indicators(
    *,
    raw_dir: Path = RAW_DIR / "economy",
    output_path: Path = CANONICAL_DIR / "economy" / "economic_indicators.csv",
    quarantine_path: Path = QUARANTINE_DIR / "economic_indicators_invalid_rows.csv",
) -> dict[str, Any]:
    ensure_directories()
    frames = _read_raw_files(raw_dir)
    if not frames:
        empty = pd.DataFrame(columns=ECONOMY_REQUIRED_COLUMNS)
        write_canonical(empty, output_path)
        return {"input_files": 0, "rows": 0, "quarantined_rows": 0, "output_path": str(output_path)}

    df = pd.concat(frames, ignore_index=True)
    raw_required_columns = [
        "observation_date",
        "indicator_id",
        "indicator_name",
        "source",
        "country",
        "frequency",
        "unit",
        "value",
        "release_date",
        "reference_period",
        "fetched_at",
    ]
    missing_raw_columns = [column for column in raw_required_columns if column not in df.columns]
    if missing_raw_columns:
        raise ValueError(f"Economy raw files are missing required columns: {missing_raw_columns}")

    df["observation_date"] = [
        _observation_date(value, frequency)
        for value, frequency in zip(df["observation_date"], df["frequency"], strict=False)
    ]
    df["value"] = pd.to_numeric(df["value"].astype(str).str.replace(",", "", regex=False), errors="coerce")
    df["release_date"] = df["release_date"].fillna("")
    df["reference_period"] = df["reference_period"].fillna("")
    df["reference_period"] = [
        _reference_period(value, observation_date, frequency)
        for value, observation_date, frequency in zip(
            df["reference_period"], df["observation_date"], df["frequency"], strict=False
        )
    ]
    df["data_status"] = "final"

    required_non_numeric = [
        "observation_date",
        "indicator_id",
        "indicator_name",
        "source",
        "country",
        "frequency",
        "unit",
        "fetched_at",
    ]
    invalid_mask = df[required_non_numeric].isna().any(axis=1)
    invalid_mask |= df[required_non_numeric].astype(str).eq("").any(axis=1)
    invalid_mask |= df["value"].isna()

    canonical = df.loc[~invalid_mask, ECONOMY_REQUIRED_COLUMNS].copy()
    quarantined = df.loc[invalid_mask].copy()
    if not quarantined.empty:
        quarantine_path.parent.mkdir(parents=True, exist_ok=True)
        quarantined["quarantine_reason"] = "required field parse/null failure"
        quarantined.to_csv(quarantine_path, index=False)

    canonical = canonical.sort_values(["indicator_id", "observation_date"]).reset_index(drop=True)
    write_canonical(canonical, output_path)
    return {
        "input_files": len(frames),
        "rows": int(len(canonical)),
        "quarantined_rows": int(len(quarantined)),
        "output_path": str(output_path),
        "quarantine_path": str(quarantine_path) if not quarantined.empty else None,
    }
