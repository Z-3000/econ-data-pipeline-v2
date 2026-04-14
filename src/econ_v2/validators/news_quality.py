from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from econ_v2.config import CANONICAL_DIR, DQ_LOG_DIR, load_news_universe, write_json
from econ_v2.schemas import NEWS_KEY_COLUMNS, NEWS_REQUIRED_COLUMNS


def _coverage(df: pd.DataFrame, expected_keywords: list[str] | None, coverage_mode: str) -> dict[str, Any]:
    active = {row["keyword_id"] for row in load_news_universe(active_only=True)}
    expected = set(expected_keywords or active)
    observed = set(df["keyword_id"].dropna().astype(str).unique()) if "keyword_id" in df else set()
    extra = sorted(observed - active)
    missing = sorted(expected - observed) if coverage_mode == "all" else []
    return {
        "expected_count": len(expected),
        "observed_count": len(observed),
        "missing": missing,
        "extra_not_in_universe": extra,
    }


def validate_news_articles(
    *,
    path: Path = CANONICAL_DIR / "news" / "news_articles.csv",
    output_path: Path | None = None,
    expected_keywords: list[str] | None = None,
    coverage_mode: str = "all",
) -> dict[str, Any]:
    errors: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []
    report: dict[str, Any] = {
        "dataset": "news_articles",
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
    if df.empty and coverage_mode != "none":
        errors.append({"rule": "non_empty", "message": "News canonical file has no rows"})

    missing_columns = [column for column in NEWS_REQUIRED_COLUMNS if column not in df.columns]
    if missing_columns:
        errors.append({"rule": "required_columns", "missing_columns": missing_columns})
        report["ok"] = False
        _write_report(report, output_path)
        return report

    duplicate_count = int(df.duplicated(NEWS_KEY_COLUMNS).sum())
    report["duplicate_count"] = duplicate_count
    if duplicate_count:
        errors.append({"rule": "unique_key", "count": duplicate_count, "key": NEWS_KEY_COLUMNS})

    parsed_dates = pd.to_datetime(df["published_at"], errors="coerce", utc=True)
    date_parse_fail_count = int(parsed_dates.isna().sum())
    report["date_parse_fail_count"] = date_parse_fail_count
    if date_parse_fail_count:
        errors.append({"rule": "published_at_parse", "count": date_parse_fail_count})

    null_count_by_column = df[NEWS_REQUIRED_COLUMNS].isna().sum().astype(int).to_dict()
    report["null_count_by_column"] = null_count_by_column
    for column in ["published_at", "keyword_id", "keyword", "source", "title", "link", "fetched_at"]:
        count = int(null_count_by_column.get(column, 0))
        empty_count = int(df[column].astype(str).eq("").sum())
        if count or empty_count:
            errors.append({"rule": "not_null_or_empty", "column": column, "null_count": count, "empty_count": empty_count})

    status_values = sorted(set(df["data_status"].dropna().astype(str)))
    report["data_status_values"] = status_values
    invalid_status = sorted(set(status_values) - {"final"})
    if invalid_status:
        errors.append({"rule": "data_status_allowed", "invalid": invalid_status})

    coverage = _coverage(df, expected_keywords, coverage_mode)
    report["coverage_by_keyword"] = coverage
    if coverage_mode == "all" and coverage["missing"]:
        errors.append({"rule": "keyword_coverage", "missing": coverage["missing"]})
    if coverage["extra_not_in_universe"]:
        errors.append({"rule": "keyword_not_in_universe", "extra": coverage["extra_not_in_universe"]})

    report["ok"] = not errors
    _write_report(report, output_path)
    return report


def _write_report(report: dict[str, Any], output_path: Path | None) -> None:
    if output_path is None:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        output_path = DQ_LOG_DIR / f"news_quality_{stamp}.json"
    write_json(output_path, report)
