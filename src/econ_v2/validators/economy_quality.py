from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from econ_v2.config import CANONICAL_DIR, DQ_LOG_DIR, load_economy_universe, write_json
from econ_v2.schemas import ECONOMY_KEY_COLUMNS, ECONOMY_NUMERIC_COLUMNS, ECONOMY_REQUIRED_COLUMNS


def _coverage(
    df: pd.DataFrame,
    expected_indicators: list[str] | None,
    coverage_mode: str,
) -> dict[str, Any]:
    active = {row["indicator_id"] for row in load_economy_universe(active_only=True)}
    expected = set(expected_indicators or active)
    observed = set(df["indicator_id"].dropna().astype(str).unique()) if "indicator_id" in df else set()
    extra = sorted(observed - active)
    missing = sorted(expected - observed) if coverage_mode == "all" else []
    return {
        "expected_count": len(expected),
        "observed_count": len(observed),
        "missing": missing,
        "extra_not_in_universe": extra,
    }


def _frequency_warnings(df: pd.DataFrame) -> list[dict[str, Any]]:
    warnings: list[dict[str, Any]] = []
    parsed = df.assign(observation_date=pd.to_datetime(df["observation_date"], errors="coerce"))
    for indicator_id, group in parsed.dropna(subset=["observation_date"]).groupby("indicator_id"):
        frequency = str(group["frequency"].iloc[0]).upper()
        dates = group["observation_date"].sort_values().drop_duplicates()
        if len(dates) < 3:
            continue
        median_days = dates.diff().dt.days.dropna().median()
        if pd.isna(median_days):
            continue
        if frequency == "D" and median_days > 10:
            warnings.append({"rule": "frequency_gap", "indicator_id": indicator_id, "frequency": frequency, "median_days": float(median_days)})
        elif frequency == "M" and not 20 <= median_days <= 45:
            warnings.append({"rule": "frequency_gap", "indicator_id": indicator_id, "frequency": frequency, "median_days": float(median_days)})
        elif frequency == "Q" and not 70 <= median_days <= 110:
            warnings.append({"rule": "frequency_gap", "indicator_id": indicator_id, "frequency": frequency, "median_days": float(median_days)})
        elif frequency == "A" and not 320 <= median_days <= 400:
            warnings.append({"rule": "frequency_gap", "indicator_id": indicator_id, "frequency": frequency, "median_days": float(median_days)})
    return warnings


def validate_economy_indicators(
    *,
    path: Path = CANONICAL_DIR / "economy" / "economic_indicators.csv",
    output_path: Path | None = None,
    expected_indicators: list[str] | None = None,
    coverage_mode: str = "all",
) -> dict[str, Any]:
    errors: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []
    report: dict[str, Any] = {
        "dataset": "economic_indicators",
        "path": str(path),
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "errors": errors,
        "warnings": warnings,
    }

    if not path.exists():
        errors.append({"rule": "file_exists", "message": f"Missing canonical file: {path}"})
        report["ok"] = False
        _write_report(report, output_path)
        return report

    df = pd.read_csv(path)
    report["row_count"] = int(len(df))
    missing_columns = [column for column in ECONOMY_REQUIRED_COLUMNS if column not in df.columns]
    if missing_columns:
        errors.append({"rule": "required_columns", "missing_columns": missing_columns})
        report["ok"] = False
        _write_report(report, output_path)
        return report

    duplicate_count = int(df.duplicated(ECONOMY_KEY_COLUMNS).sum())
    report["duplicate_count"] = duplicate_count
    if duplicate_count:
        errors.append({"rule": "unique_key", "count": duplicate_count, "key": ECONOMY_KEY_COLUMNS})

    parsed_dates = pd.to_datetime(df["observation_date"], errors="coerce")
    date_parse_fail_count = int(parsed_dates.isna().sum())
    report["date_parse_fail_count"] = date_parse_fail_count
    if date_parse_fail_count:
        errors.append({"rule": "observation_date_parse", "count": date_parse_fail_count})

    numeric_failures = {}
    for column in ECONOMY_NUMERIC_COLUMNS:
        parsed = pd.to_numeric(df[column], errors="coerce")
        numeric_failures[column] = int(parsed.isna().sum())
    report["numeric_parse_fail_count"] = numeric_failures
    for column, count in numeric_failures.items():
        if count:
            errors.append({"rule": "numeric_parse", "column": column, "count": count})

    null_count_by_column = df[ECONOMY_REQUIRED_COLUMNS].isna().sum().astype(int).to_dict()
    report["null_count_by_column"] = null_count_by_column
    for column in ["value", "source", "unit", "frequency"]:
        count = int(null_count_by_column.get(column, 0))
        empty_count = int(df[column].astype(str).eq("").sum())
        if count or empty_count:
            errors.append({"rule": "not_null_or_empty", "column": column, "null_count": count, "empty_count": empty_count})

    warnings.extend(_frequency_warnings(df))

    coverage = _coverage(df, expected_indicators, coverage_mode)
    report["coverage_by_indicator"] = coverage
    if coverage_mode == "all" and coverage["missing"]:
        errors.append({"rule": "indicator_coverage", "missing": coverage["missing"]})
    if coverage["extra_not_in_universe"]:
        errors.append({"rule": "indicator_not_in_universe", "extra": coverage["extra_not_in_universe"]})

    report["ok"] = not errors
    _write_report(report, output_path)
    return report


def _write_report(report: dict[str, Any], output_path: Path | None) -> None:
    if output_path is None:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        output_path = DQ_LOG_DIR / f"economy_quality_{stamp}.json"
    write_json(output_path, report)

