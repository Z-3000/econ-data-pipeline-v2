from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from econ_v2.config import DQ_LOG_DIR, write_json


def _check_family(path: Path) -> str | None:
    match = re.match(r"^(?P<family>.+)_\d{8}T\d{6}Z$", path.stem)
    if match is None:
        return None
    return match.group("family")


def _load_latest_check_reports() -> list[dict[str, Any]]:
    reports_by_family: dict[str, dict[str, Any]] = {}
    for path in sorted(DQ_LOG_DIR.glob("*.json"), key=lambda item: item.stat().st_mtime, reverse=True):
        family = _check_family(path)
        if family is None or family in reports_by_family:
            continue
        try:
            with path.open("r", encoding="utf-8") as handle:
                payload = json.load(handle)
            payload["_path"] = str(path)
            payload["_check_family"] = family
            reports_by_family[family] = payload
        except json.JSONDecodeError:
            reports_by_family[family] = {
                "_path": str(path),
                "_check_family": family,
                "ok": False,
                "errors": [{"rule": "json_decode"}],
            }
    return list(reports_by_family.values())


def write_dq_report(*, report_type: str, output_dir: Path = DQ_LOG_DIR) -> dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    checked_at = datetime.now(timezone.utc)
    recent = _load_latest_check_reports()
    payload = {
        "report_type": report_type,
        "written_at": checked_at.isoformat(),
        "ok": all(report.get("ok", False) for report in recent) if recent else False,
        "reports": recent,
    }
    stamp = checked_at.strftime("%Y%m%d")
    json_path = output_dir / f"{report_type}_{stamp}.json"
    md_path = output_dir / f"{report_type}_{stamp}.md"
    write_json(json_path, payload)
    _write_markdown(md_path, payload)
    return {"json_path": str(json_path), "markdown_path": str(md_path), "ok": payload["ok"]}


def _write_markdown(path: Path, payload: dict[str, Any]) -> None:
    lines = [
        f"# {payload['report_type']} DQ Report",
        "",
        f"- written_at: `{payload['written_at']}`",
        f"- ok: `{payload['ok']}`",
        "",
        "## Recent Checks",
        "",
    ]
    for report in payload.get("reports", []):
        lines.extend(
            [
                f"### {report.get('dataset', report.get('_path', 'unknown'))}",
                "",
                f"- path: `{report.get('_path', '')}`",
                f"- ok: `{report.get('ok')}`",
                f"- row_count: `{report.get('row_count', 'n/a')}`",
                f"- duplicate_count: `{report.get('duplicate_count', 'n/a')}`",
                f"- errors: `{len(report.get('errors', []))}`",
                f"- warnings: `{len(report.get('warnings', []))}`",
                "",
            ]
        )
    path.write_text("\n".join(lines), encoding="utf-8")
