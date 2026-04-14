from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from econ_v2.config import (
    CANONICAL_DIR,
    RAW_DIR,
    config_summary,
    ensure_directories,
    get_bucket,
)


def _csv_or_list(values: list[str] | None) -> list[str] | None:
    if not values:
        return None
    result: list[str] = []
    for value in values:
        result.extend([item.strip() for item in value.split(",") if item.strip()])
    return result or None


def _print(payload: dict[str, Any]) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))


def _exit_for_report(report: dict[str, Any]) -> int:
    _print(report)
    return 0 if report.get("ok") else 1


def _exit_for_collection(report: dict[str, Any], *, requested_key: str, successful_key: str) -> int:
    requested = int(report.get(requested_key, 0))
    successful = int(report.get(successful_key, 0))
    report["ok"] = requested > 0 and requested == successful
    if not report["ok"]:
        report["errors"] = [
            {
                "rule": "collection_complete",
                "requested": requested,
                "successful": successful,
                "log_path": report.get("log_path"),
            }
        ]
    _print(report)
    return 0 if report["ok"] else 1


def _add_common_dates(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--start", required=True, dest="start_date")
    parser.add_argument("--end", required=True, dest="end_date")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="econ-v2")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("validate-config")

    collect_stock = sub.add_parser("collect-stock")
    _add_common_dates(collect_stock)
    collect_stock.add_argument("--market", choices=["KR", "US"])
    collect_stock.add_argument("--symbols", nargs="*")
    collect_stock.add_argument("--raw-dir", type=Path, default=RAW_DIR / "stock")

    collect_fred = sub.add_parser("collect-fred")
    _add_common_dates(collect_fred)
    collect_fred.add_argument("--indicator-ids", nargs="*")
    collect_fred.add_argument("--raw-dir", type=Path, default=RAW_DIR / "economy")

    collect_ecos = sub.add_parser("collect-ecos")
    _add_common_dates(collect_ecos)
    collect_ecos.add_argument("--indicator-ids", nargs="*")
    collect_ecos.add_argument("--raw-dir", type=Path, default=RAW_DIR / "economy")

    collect_commodities = sub.add_parser("collect-commodities")
    _add_common_dates(collect_commodities)
    collect_commodities.add_argument("--indicator-ids", nargs="*")
    collect_commodities.add_argument("--raw-dir", type=Path, default=RAW_DIR / "economy")

    collect_news = sub.add_parser("collect-news")
    collect_news.add_argument("--keywords", nargs="*")
    collect_news.add_argument("--display", type=int)
    collect_news.add_argument("--sort", choices=["sim", "date"])
    collect_news.add_argument("--raw-dir", type=Path, default=RAW_DIR / "news")

    normalize_stock = sub.add_parser("normalize-stock")
    normalize_stock.add_argument("--raw-dir", type=Path, default=RAW_DIR / "stock")
    normalize_stock.add_argument("--output-path", type=Path, default=CANONICAL_DIR / "stock" / "daily_bars.csv")
    normalize_stock.add_argument("--quarantine-path", type=Path)

    normalize_economy = sub.add_parser("normalize-economy")
    normalize_economy.add_argument("--raw-dir", type=Path, default=RAW_DIR / "economy")
    normalize_economy.add_argument("--output-path", type=Path, default=CANONICAL_DIR / "economy" / "economic_indicators.csv")
    normalize_economy.add_argument("--quarantine-path", type=Path)

    normalize_news = sub.add_parser("normalize-news")
    normalize_news.add_argument("--raw-dir", type=Path, default=RAW_DIR / "news")
    normalize_news.add_argument("--output-path", type=Path, default=CANONICAL_DIR / "news" / "news_articles.csv")
    normalize_news.add_argument("--quarantine-path", type=Path)

    validate_stock = sub.add_parser("validate-stock")
    validate_stock.add_argument("--path", type=Path, default=CANONICAL_DIR / "stock" / "daily_bars.csv")
    validate_stock.add_argument("--report-path", type=Path)
    validate_stock.add_argument("--symbols", nargs="*")
    validate_stock.add_argument("--coverage-mode", choices=["all", "present", "none"], default="all")

    validate_economy = sub.add_parser("validate-economy")
    validate_economy.add_argument("--path", type=Path, default=CANONICAL_DIR / "economy" / "economic_indicators.csv")
    validate_economy.add_argument("--report-path", type=Path)
    validate_economy.add_argument("--indicator-ids", nargs="*")
    validate_economy.add_argument("--coverage-mode", choices=["all", "present", "none"], default="all")

    validate_news = sub.add_parser("validate-news")
    validate_news.add_argument("--path", type=Path, default=CANONICAL_DIR / "news" / "news_articles.csv")
    validate_news.add_argument("--report-path", type=Path)
    validate_news.add_argument("--keywords", nargs="*")
    validate_news.add_argument("--coverage-mode", choices=["all", "present", "none"], default="all")

    create_bucket = sub.add_parser("create-bucket")
    create_bucket.add_argument("--bucket", default=get_bucket("backfill"))

    load_stock = sub.add_parser("load-stock")
    load_stock.add_argument("--bucket", required=True)
    load_stock.add_argument("--csv-path", type=Path, default=CANONICAL_DIR / "stock" / "daily_bars.csv")
    load_stock.add_argument("--batch-size", type=int, default=1000)

    load_economy = sub.add_parser("load-economy")
    load_economy.add_argument("--bucket", required=True)
    load_economy.add_argument("--csv-path", type=Path, default=CANONICAL_DIR / "economy" / "economic_indicators.csv")
    load_economy.add_argument("--batch-size", type=int, default=1000)

    load_news = sub.add_parser("load-news")
    load_news.add_argument("--bucket", required=True)
    load_news.add_argument("--csv-path", type=Path, default=CANONICAL_DIR / "news" / "news_articles.csv")
    load_news.add_argument("--batch-size", type=int, default=1000)

    csv_vs_influx = sub.add_parser("validate-csv-vs-influx")
    csv_vs_influx.add_argument("--bucket", required=True)
    csv_vs_influx.add_argument("--dataset", choices=["all", "stock", "economy"], default="all")
    csv_vs_influx.add_argument("--stock-csv-path", type=Path, default=CANONICAL_DIR / "stock" / "daily_bars.csv")
    csv_vs_influx.add_argument("--economy-csv-path", type=Path, default=CANONICAL_DIR / "economy" / "economic_indicators.csv")
    csv_vs_influx.add_argument("--report-path", type=Path)

    dq_report = sub.add_parser("dq-report")
    dq_report.add_argument("--report-type", choices=["backfill", "daily"], default="backfill")

    return parser


def main(argv: list[str] | None = None) -> int:
    ensure_directories()
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "validate-config":
        summary = config_summary()
        summary["ok"] = summary["stock_active_count"] == 63
        if not summary["ok"]:
            summary["errors"] = [{"rule": "stock_active_count", "expected": 63, "actual": summary["stock_active_count"]}]
        _print(summary)
        return 0 if summary["ok"] else 1

    if args.command == "collect-stock":
        from econ_v2.collectors.stock_yfinance import collect_daily_bars

        return _exit_for_collection(
            collect_daily_bars(
                start_date=args.start_date,
                end_date=args.end_date,
                market=args.market,
                symbols=_csv_or_list(args.symbols),
                raw_dir=args.raw_dir,
            ),
            requested_key="requested_symbols",
            successful_key="successful_symbols",
        )

    if args.command == "collect-fred":
        from econ_v2.collectors.economy_fred import collect_fred

        return _exit_for_collection(
            collect_fred(
                start_date=args.start_date,
                end_date=args.end_date,
                indicator_ids=_csv_or_list(args.indicator_ids),
                raw_dir=args.raw_dir,
            ),
            requested_key="requested_indicators",
            successful_key="successful_indicators",
        )

    if args.command == "collect-ecos":
        from econ_v2.collectors.economy_ecos import collect_ecos

        return _exit_for_collection(
            collect_ecos(
                start_date=args.start_date,
                end_date=args.end_date,
                indicator_ids=_csv_or_list(args.indicator_ids),
                raw_dir=args.raw_dir,
            ),
            requested_key="requested_indicators",
            successful_key="successful_indicators",
        )

    if args.command == "collect-commodities":
        from econ_v2.collectors.commodity_yfinance import collect_commodities

        return _exit_for_collection(
            collect_commodities(
                start_date=args.start_date,
                end_date=args.end_date,
                indicator_ids=_csv_or_list(args.indicator_ids),
                raw_dir=args.raw_dir,
            ),
            requested_key="requested_indicators",
            successful_key="successful_indicators",
        )

    if args.command == "collect-news":
        from econ_v2.collectors.news_naver import collect_naver_news

        return _exit_for_collection(
            collect_naver_news(
                keywords=_csv_or_list(args.keywords),
                raw_dir=args.raw_dir,
                display=args.display,
                sort=args.sort,
            ),
            requested_key="requested_keywords",
            successful_key="successful_keywords",
        )

    if args.command == "normalize-stock":
        from econ_v2.normalizers.stock_daily_bars import normalize_stock_daily_bars

        kwargs = {
            "raw_dir": args.raw_dir,
            "output_path": args.output_path,
        }
        if args.quarantine_path:
            kwargs["quarantine_path"] = args.quarantine_path
        _print(normalize_stock_daily_bars(**kwargs))
        return 0

    if args.command == "normalize-economy":
        from econ_v2.normalizers.economy_indicators import normalize_economy_indicators

        kwargs = {
            "raw_dir": args.raw_dir,
            "output_path": args.output_path,
        }
        if args.quarantine_path:
            kwargs["quarantine_path"] = args.quarantine_path
        _print(normalize_economy_indicators(**kwargs))
        return 0

    if args.command == "normalize-news":
        from econ_v2.normalizers.news_articles import normalize_news_articles

        kwargs = {
            "raw_dir": args.raw_dir,
            "output_path": args.output_path,
        }
        if args.quarantine_path:
            kwargs["quarantine_path"] = args.quarantine_path
        _print(normalize_news_articles(**kwargs))
        return 0

    if args.command == "validate-stock":
        from econ_v2.validators.stock_quality import validate_stock_daily_bars

        return _exit_for_report(
            validate_stock_daily_bars(
                path=args.path,
                output_path=args.report_path,
                expected_symbols=_csv_or_list(args.symbols),
                coverage_mode=args.coverage_mode,
            )
        )

    if args.command == "validate-economy":
        from econ_v2.validators.economy_quality import validate_economy_indicators

        return _exit_for_report(
            validate_economy_indicators(
                path=args.path,
                output_path=args.report_path,
                expected_indicators=_csv_or_list(args.indicator_ids),
                coverage_mode=args.coverage_mode,
            )
        )

    if args.command == "validate-news":
        from econ_v2.validators.news_quality import validate_news_articles

        return _exit_for_report(
            validate_news_articles(
                path=args.path,
                output_path=args.report_path,
                expected_keywords=_csv_or_list(args.keywords),
                coverage_mode=args.coverage_mode,
            )
        )

    if args.command == "create-bucket":
        from econ_v2.loaders.influxdb import create_or_check_bucket

        _print(create_or_check_bucket(args.bucket))
        return 0

    if args.command == "load-stock":
        from econ_v2.loaders.influxdb import load_stock_to_influx

        _print(load_stock_to_influx(csv_path=args.csv_path, bucket=args.bucket, batch_size=args.batch_size))
        return 0

    if args.command == "load-economy":
        from econ_v2.loaders.influxdb import load_economy_to_influx

        _print(load_economy_to_influx(csv_path=args.csv_path, bucket=args.bucket, batch_size=args.batch_size))
        return 0

    if args.command == "load-news":
        from econ_v2.loaders.influxdb import load_news_to_influx

        _print(load_news_to_influx(csv_path=args.csv_path, bucket=args.bucket, batch_size=args.batch_size))
        return 0

    if args.command == "validate-csv-vs-influx":
        from econ_v2.validators.csv_vs_influx import (
            validate_economy_csv_vs_influx,
            validate_stock_csv_vs_influx,
        )

        reports = []
        if args.dataset in {"all", "stock"}:
            reports.append(
                validate_stock_csv_vs_influx(csv_path=args.stock_csv_path, bucket=args.bucket, output_path=args.report_path)
            )
        if args.dataset in {"all", "economy"}:
            reports.append(
                validate_economy_csv_vs_influx(csv_path=args.economy_csv_path, bucket=args.bucket, output_path=args.report_path)
            )
        combined = {"ok": all(report.get("ok") for report in reports), "reports": reports}
        return _exit_for_report(combined)

    if args.command == "dq-report":
        from econ_v2.reports.dq_report import write_dq_report

        report = write_dq_report(report_type=args.report_type)
        _print(report)
        return 0 if report.get("ok") else 1

    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
