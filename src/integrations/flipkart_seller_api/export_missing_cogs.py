"""Export a fill-template for missing COGS rows from the monthly Flipkart API summary."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd

from .cogs_join import MONTHLY_SUMMARY_FILENAME, build_cogs_join_diagnostics, load_manual_cogs
from .config import load_config, resolve_repo_path
from .db import utc_now


OUTPUT_TEMPLATE_FILENAME = "api_missing_cogs_input_template.csv"
OUTPUT_SUMMARY_FILENAME = "api_missing_cogs_summary.json"
DEFAULT_MONTHLY_SUMMARY_PATH = f"data/output/flipkart_api_pnl/{MONTHLY_SUMMARY_FILENAME}"
DEFAULT_MANUAL_COGS_PATH = "data/input/flipkart_api_pnl/manual_cogs.csv"


def _safe_text(value: Any) -> str:
    if value in (None, ""):
        return ""
    text = str(value).strip()
    return "" if text.lower() == "nan" else text


def _safe_number(value: Any) -> float | None:
    if value in (None, ""):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if pd.isna(number):
        return None
    return number


def _monthly_summary_path(monthly_summary_path: str | Path | None) -> Path:
    if monthly_summary_path is not None:
        return resolve_repo_path(str(monthly_summary_path))
    return resolve_repo_path(DEFAULT_MONTHLY_SUMMARY_PATH)


def _manual_cogs_path(cogs_csv_path: str | Path | None) -> Path:
    if cogs_csv_path is not None:
        return resolve_repo_path(str(cogs_csv_path))
    return resolve_repo_path(DEFAULT_MANUAL_COGS_PATH)


def _load_monthly_summary(monthly_summary_path: str | Path | None) -> tuple[pd.DataFrame, str]:
    path = _monthly_summary_path(monthly_summary_path)
    if not path.exists():
        return pd.DataFrame(), str(path)
    try:
        return pd.read_csv(path), str(path)
    except Exception:
        return pd.DataFrame(), str(path)


def _manual_cogs_maps(cogs_frame: pd.DataFrame) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    by_sku: dict[str, dict[str, Any]] = {}
    by_fsn: dict[str, dict[str, Any]] = {}
    for record in cogs_frame.to_dict("records"):
        sku = _safe_text(record.get("sku"))
        fsn = _safe_text(record.get("fsn"))
        if sku and sku not in by_sku:
            by_sku[sku] = record
        if fsn and fsn not in by_fsn:
            by_fsn[fsn] = record
    return by_sku, by_fsn


def _has_numeric_cogs(record: dict[str, Any] | None) -> bool:
    if not record:
        return False
    return _safe_number(record.get("cogs")) is not None


def _current_cogs_status(match_record: dict[str, Any] | None, matched_key: str) -> str:
    if match_record is None:
        return "COGS_PENDING"
    if _has_numeric_cogs(match_record):
        return "COGS_READY"
    return "COGS_INVALID" if matched_key else "COGS_PENDING"


def _current_notes(match_record: dict[str, Any] | None, matched_key: str) -> str:
    if match_record is None:
        return "No manual COGS match found."
    if _has_numeric_cogs(match_record):
        return "Manual COGS already exists for this row."
    return "Matched manual COGS row has blank/non-numeric cogs." if matched_key else "No manual COGS match found."


def _row_total_return_count(row: dict[str, Any]) -> float:
    total_return_count = _safe_number(row.get("total_return_count"))
    if total_return_count is not None:
        return total_return_count
    customer_return_count = _safe_number(row.get("customer_return_count")) or 0.0
    courier_return_count = _safe_number(row.get("courier_return_count")) or 0.0
    return customer_return_count + courier_return_count


def _numeric_sort_value(row: dict[str, Any], column: str) -> float:
    value = _safe_number(row.get(column))
    return 0.0 if value is None else value


def _dedupe_key(row: dict[str, Any], source_index: int) -> str:
    sku = _safe_text(row.get("sku"))
    if sku:
        return f"sku:{sku}"
    fsn = _safe_text(row.get("fsn"))
    if fsn:
        return f"fsn:{fsn}"
    return f"row:{source_index}"


def _sort_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(
        rows,
        key=lambda row: (
            -_numeric_sort_value(row, "ordered_qty"),
            -_row_total_return_count(row),
            _safe_text(row.get("product_title")).lower(),
            _safe_text(row.get("sku")).lower(),
            _safe_text(row.get("fsn")).lower(),
        ),
    )


def build_missing_cogs_template(
    monthly_summary_path: str | Path | None = None,
    cogs_csv_path: str | Path | None = None,
) -> dict[str, Any]:
    monthly_frame, monthly_path = _load_monthly_summary(monthly_summary_path)
    if monthly_frame.empty and not Path(monthly_path).exists():
        return {
            "status": "ERROR",
            "message": "Run monthly sync first.",
            "input_monthly_summary": monthly_path,
            "cogs_csv": str(_manual_cogs_path(cogs_csv_path)),
            "missing_cogs_rows": 0,
            "output_paths": {},
            "validation": {},
        }

    manual_cogs_load = load_manual_cogs(cogs_csv_path)
    manual_cogs_frame = manual_cogs_load["frame"] if manual_cogs_load.get("status") == "READY" else pd.DataFrame()
    diagnostics = build_cogs_join_diagnostics(monthly_frame, manual_cogs_frame)
    manual_by_sku, manual_by_fsn = _manual_cogs_maps(manual_cogs_frame)

    missing_rows: list[dict[str, Any]] = []
    skipped_ready_rows = 0

    for source_index, row in enumerate(monthly_frame.to_dict("records")):
        sku = _safe_text(row.get("sku"))
        fsn = _safe_text(row.get("fsn"))
        match_record = manual_by_sku.get(sku) if sku else None
        matched_key = "SKU" if match_record is not None else ""
        if match_record is None and fsn:
            match_record = manual_by_fsn.get(fsn)
            matched_key = "FSN" if match_record is not None else ""

        if _has_numeric_cogs(match_record):
            skipped_ready_rows += 1
            continue

        missing_rows.append(
            {
                "_source_index": source_index,
                "sku": sku,
                "fsn": fsn,
                "product_title": _safe_text(row.get("product_title")),
                "ordered_qty": _safe_number(row.get("ordered_qty")) or 0.0,
                "customer_return_count": _safe_number(row.get("customer_return_count")) or 0.0,
                "courier_return_count": _safe_number(row.get("courier_return_count")) or 0.0,
                "customer_return_rate": _safe_number(row.get("customer_return_rate")),
                "courier_return_rate": _safe_number(row.get("courier_return_rate")),
                "current_cogs_status": _current_cogs_status(match_record, matched_key),
                "cogs": "",
                "gst_rate": "",
                "packaging_cost": "",
                "handling_cost": "",
                "notes": _current_notes(match_record, matched_key),
                "total_return_count": _row_total_return_count(row),
            }
        )

    missing_rows = _sort_rows([row for row in missing_rows if row["current_cogs_status"] != "COGS_READY"])
    deduped_rows = []
    seen_keys: set[str] = set()
    for row in missing_rows:
        dedupe_key = _dedupe_key(row, int(row.get("_source_index", 0)))
        if dedupe_key in seen_keys:
            continue
        seen_keys.add(dedupe_key)
        deduped_rows.append(row)

    output_frame = pd.DataFrame(deduped_rows)
    if not output_frame.empty:
        output_frame = output_frame[
            [
                "sku",
                "fsn",
                "product_title",
                "ordered_qty",
                "customer_return_count",
                "courier_return_count",
                "customer_return_rate",
                "courier_return_rate",
                "current_cogs_status",
                "cogs",
                "gst_rate",
                "packaging_cost",
                "handling_cost",
                "notes",
            ]
        ]
    else:
        output_frame = pd.DataFrame(
            columns=[
                "sku",
                "fsn",
                "product_title",
                "ordered_qty",
                "customer_return_count",
                "courier_return_count",
                "customer_return_rate",
                "courier_return_rate",
                "current_cogs_status",
                "cogs",
                "gst_rate",
                "packaging_cost",
                "handling_cost",
                "notes",
            ]
        )

    output_dir = load_config().output_dir
    output_dir.mkdir(parents=True, exist_ok=True)
    template_path = output_dir / OUTPUT_TEMPLATE_FILENAME
    summary_path = output_dir / OUTPUT_SUMMARY_FILENAME
    output_frame.to_csv(template_path, index=False)

    summary_payload = {
        "status": "MISSING_COGS_EXPORT_READY",
        "input_monthly_summary": monthly_path,
        "cogs_csv": manual_cogs_load.get("cogs_csv") or str(_manual_cogs_path(cogs_csv_path)),
        "manual_cogs_status": manual_cogs_load.get("status"),
        "missing_cogs_rows": int(len(output_frame.index)),
        "skipped_ready_rows": int(skipped_ready_rows),
        "monthly_summary_rows": int(len(monthly_frame.index)),
        "cogs_join_diagnostics": diagnostics,
        "output_paths": {
            "missing_cogs_template": str(template_path),
            "summary": str(summary_path),
        },
        "validation": {
            "template_written": template_path.exists(),
            "summary_written": True,
        },
        "generated_at": utc_now(),
    }
    summary_path.write_text(json.dumps(summary_payload, indent=2, sort_keys=True), encoding="utf-8")
    return summary_payload


def main() -> int:
    report = build_missing_cogs_template()
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report.get("status") != "ERROR" else 1


if __name__ == "__main__":
    raise SystemExit(main())
