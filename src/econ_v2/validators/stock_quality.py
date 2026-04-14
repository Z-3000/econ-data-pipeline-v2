from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from econ_v2.config import CANONICAL_DIR, DQ_LOG_DIR, load_stock_universe, write_json
from econ_v2.schemas import STOCK_KEY_COLUMNS, STOCK_NUMERIC_COLUMNS, STOCK_REQUIRED_COLUMNS


def _count_numeric_parse_failures(df: pd.DataFrame, columns: list[str]) -> dict[str, int]:
    failures: dict[str, int] = {}
    for column in columns:
        parsed = pd.to_numeric(df[column], errors="coerce")
        failures[column] = int(parsed.isna().sum())
    return failures


def _coverage(
    df: pd.DataFrame,
    expected_symbols: list[str] | None,
    coverage_mode: str,
) -> dict[str, Any]:
    active_symbols = {row["symbol"] for row in load_stock_universe(active_only=True)}
    expected = set(expected_symbols or active_symbols)
    observed = set(df["symbol"].dropna().astype(str).unique()) if "symbol" in df else set()
    extra = sorted(observed - active_symbols)
    missing = sorted(expected - observed) if coverage_mode == "all" else []
    return {
        "expected_count": len(expected),
        "observed_count": len(observed),
        "missing": missing,
        "extra_not_in_universe": extra,
    }


def validate_stock_daily_bars(
    *,
    path: Path = CANONICAL_DIR / "stock" / "daily_bars.csv",
    output_path: Path | None = None,
    expected_symbols: list[str] | None = None,
    coverage_mode: str = "all",
) -> dict[str, Any]:
    errors: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []
    report: dict[str, Any] = {
        "dataset": "stock_daily_bars",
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
    missing_columns = [column for column in STOCK_REQUIRED_COLUMNS if column not in df.columns]
    if missing_columns:
        errors.append({"rule": "required_columns", "missing_columns": missing_columns})
        report["ok"] = False
        _write_report(report, output_path)
        return report

    duplicate_count = int(df.duplicated(STOCK_KEY_COLUMNS).sum())
    report["duplicate_count"] = duplicate_count
    if duplicate_count:
        errors.append({"rule": "unique_key", "count": duplicate_count, "key": STOCK_KEY_COLUMNS})

    parsed_dates = pd.to_datetime(df["trading_date"], errors="coerce")
    date_parse_fail_count = int(parsed_dates.isna().sum())
    report["date_parse_fail_count"] = date_parse_fail_count
    if date_parse_fail_count:
        errors.append({"rule": "trading_date_parse", "count": date_parse_fail_count})

    numeric_failures = _count_numeric_parse_failures(df, STOCK_NUMERIC_COLUMNS)
    report["numeric_parse_fail_count"] = numeric_failures
    for column, count in numeric_failures.items():
        if count:
            errors.append({"rule": "numeric_parse", "column": column, "count": count})

    numeric = df.copy()
    for column in STOCK_NUMERIC_COLUMNS:
        numeric[column] = pd.to_numeric(numeric[column], errors="coerce")

    low_high = int((numeric["low"] > numeric["high"]).sum())
    low_open_high = int(((numeric["open"] < numeric["low"]) | (numeric["open"] > numeric["high"])).sum())
    low_close_high = int(((numeric["close"] < numeric["low"]) | (numeric["close"] > numeric["high"])).sum())
    report["ohlc_violation_count"] = {
        "low_gt_high": low_high,
        "open_outside_low_high": low_open_high,
        "close_outside_low_high": low_close_high,
    }
    for rule, count in report["ohlc_violation_count"].items():
        if count:
            errors.append({"rule": rule, "count": count})

    negative_volume = int((numeric["volume"] < 0).sum())
    non_index_zero_volume = int(
        ((numeric["volume"] == 0) & (df["asset_type"].astype(str) != "index")).sum()
    )
    adj_close_null = int(numeric["adj_close"].isna().sum())
    report["volume_negative_count"] = negative_volume
    report["non_index_zero_volume_count"] = non_index_zero_volume
    report["adj_close_null_count"] = adj_close_null
    if negative_volume:
        errors.append({"rule": "volume_non_negative", "count": negative_volume})
    if non_index_zero_volume:
        errors.append({"rule": "zero_volume_only_allowed_for_index", "count": non_index_zero_volume})
    if adj_close_null:
        errors.append({"rule": "adj_close_not_null", "count": adj_close_null})

    null_count_by_column = df[STOCK_REQUIRED_COLUMNS].isna().sum().astype(int).to_dict()
    report["null_count_by_column"] = null_count_by_column
    for column, count in null_count_by_column.items():
        if count:
            errors.append({"rule": "not_null", "column": column, "count": count})

    coverage = _coverage(df, expected_symbols, coverage_mode)
    report["coverage_by_symbol"] = coverage
    if coverage_mode == "all" and coverage["missing"]:
        errors.append({"rule": "symbol_coverage", "missing": coverage["missing"]})
    if coverage["extra_not_in_universe"]:
        errors.append({"rule": "symbol_not_in_universe", "extra": coverage["extra_not_in_universe"]})

    report["ok"] = not errors
    _write_report(report, output_path)
    return report


def _write_report(report: dict[str, Any], output_path: Path | None) -> None:
    if output_path is None:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        output_path = DQ_LOG_DIR / f"stock_quality_{stamp}.json"
    write_json(output_path, report)

