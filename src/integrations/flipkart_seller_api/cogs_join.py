"""Manual COGS join helpers for the isolated Flipkart API P&L app."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd

from .config import load_config, resolve_repo_path
from .db import utc_now


DEFAULT_MANUAL_COGS_PATH = "data/input/flipkart_api_pnl/manual_cogs.csv"
MONTHLY_SUMMARY_FILENAME = "api_monthly_fsn_sku_summary.csv"
MONTHLY_SUMMARY_WITH_COGS_FILENAME = "api_monthly_fsn_sku_summary_with_cogs.csv"
COGS_JOIN_SUMMARY_FILENAME = "api_cogs_join_summary.json"

REQUIRED_COGS_COLUMNS = {"sku", "fsn", "cogs"}
OPTIONAL_COGS_COLUMNS = {"product_title", "gst_rate", "packaging_cost", "handling_cost", "notes"}
NUMERIC_COGS_COLUMNS = ("cogs", "gst_rate", "packaging_cost", "handling_cost")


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


def _safe_number_or_zero(value: Any) -> float:
    number = _safe_number(value)
    return 0.0 if number is None else number


def _normalize_text_frame(frame: pd.DataFrame, columns: tuple[str, ...]) -> pd.DataFrame:
    normalized = frame.copy()
    for column in columns:
        if column in normalized.columns:
            normalized[column] = normalized[column].fillna("").astype(str).map(lambda value: _safe_text(value))
    return normalized


def _normalize_numeric_frame(frame: pd.DataFrame, columns: tuple[str, ...]) -> pd.DataFrame:
    normalized = frame.copy()
    for column in columns:
        if column in normalized.columns:
            normalized[column] = pd.to_numeric(normalized[column], errors="coerce")
    return normalized


def _monthly_summary_path(monthly_summary_path: str | Path | None) -> Path:
    if monthly_summary_path is not None:
        return resolve_repo_path(str(monthly_summary_path))
    return load_config().output_dir / MONTHLY_SUMMARY_FILENAME


def _manual_cogs_path(cogs_csv_path: str | Path | None) -> Path:
    if cogs_csv_path is not None:
        return resolve_repo_path(str(cogs_csv_path))
    return resolve_repo_path(DEFAULT_MANUAL_COGS_PATH)


def _safe_number_or_none(value: Any) -> float | None:
    return _safe_number(value)


def _monthly_value(frame: pd.DataFrame, row_index: int, column: str) -> Any:
    if column not in frame.columns or row_index >= len(frame.index):
        return None
    return frame.iloc[row_index].get(column)


def _unique_nonempty_count(frame: pd.DataFrame, column: str) -> int:
    if frame.empty or column not in frame.columns:
        return 0
    values = frame[column].fillna("").astype(str).map(_safe_text)
    return int(values.ne("").sum())


def _numeric_row_count(frame: pd.DataFrame, column: str) -> int:
    if frame.empty or column not in frame.columns:
        return 0
    values = pd.to_numeric(frame[column], errors="coerce")
    return int(values.notna().sum())


def _manual_cogs_match_maps(cogs_frame: pd.DataFrame) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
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


def _manual_cogs_numeric_value(record: dict[str, Any] | None) -> float | None:
    if not record:
        return None
    return _safe_number(record.get("cogs"))


def build_cogs_join_diagnostics(monthly_frame: pd.DataFrame, cogs_frame: pd.DataFrame) -> dict[str, Any]:
    cogs_by_sku, cogs_by_fsn = _manual_cogs_match_maps(cogs_frame)
    monthly_rows = monthly_frame.to_dict("records")
    manual_rows = cogs_frame.to_dict("records")

    manual_cogs_rows = int(len(cogs_frame.index))
    manual_cogs_rows_with_sku = int(sum(1 for record in manual_rows if _safe_text(record.get("sku"))))
    manual_cogs_rows_with_fsn = int(sum(1 for record in manual_rows if _safe_text(record.get("fsn"))))
    manual_cogs_rows_with_numeric_cogs = int(sum(1 for record in manual_rows if _safe_number(record.get("cogs")) is not None))
    monthly_summary_sku_count = _unique_nonempty_count(monthly_frame, "sku")
    monthly_summary_fsn_count = _unique_nonempty_count(monthly_frame, "fsn")

    matched_by_sku_count = 0
    matched_by_fsn_count = 0
    unmatched_monthly_rows = 0
    for record in monthly_rows:
        sku = _safe_text(record.get("sku"))
        fsn = _safe_text(record.get("fsn"))
        sku_match = cogs_by_sku.get(sku) if sku else None
        if _manual_cogs_numeric_value(sku_match) is not None:
            matched_by_sku_count += 1
            continue
        fsn_match = cogs_by_fsn.get(fsn) if fsn else None
        if _manual_cogs_numeric_value(fsn_match) is not None:
            matched_by_fsn_count += 1
            continue
        unmatched_monthly_rows += 1

    if manual_cogs_rows == 0:
        likely_issue = "manual_cogs.csv appears empty"
    elif manual_cogs_rows_with_numeric_cogs == 0:
        likely_issue = "manual_cogs.csv has rows but cogs values are blank/non-numeric"
    elif matched_by_sku_count + matched_by_fsn_count == 0:
        likely_issue = "manual_cogs.csv has COGS but SKU/FSN do not match monthly summary"
    else:
        likely_issue = "manual_cogs.csv partially matches monthly summary"

    return {
        "manual_cogs_rows": manual_cogs_rows,
        "manual_cogs_rows_with_sku": manual_cogs_rows_with_sku,
        "manual_cogs_rows_with_fsn": manual_cogs_rows_with_fsn,
        "manual_cogs_rows_with_numeric_cogs": manual_cogs_rows_with_numeric_cogs,
        "monthly_summary_sku_count": monthly_summary_sku_count,
        "monthly_summary_fsn_count": monthly_summary_fsn_count,
        "matched_by_sku_count": matched_by_sku_count,
        "matched_by_fsn_count": matched_by_fsn_count,
        "unmatched_monthly_rows": unmatched_monthly_rows,
        "likely_issue": likely_issue,
    }


def _match_manual_cogs_record(
    row: dict[str, Any],
    cogs_by_sku: dict[str, dict[str, Any]],
    cogs_by_fsn: dict[str, dict[str, Any]],
) -> tuple[dict[str, Any] | None, str]:
    sku = _safe_text(row.get("sku"))
    if sku and sku in cogs_by_sku:
        return cogs_by_sku[sku], "SKU"
    fsn = _safe_text(row.get("fsn"))
    if fsn and fsn in cogs_by_fsn:
        return cogs_by_fsn[fsn], "FSN"
    return None, ""


def _row_total_return_count(row: dict[str, Any]) -> float:
    total_return_count = _safe_number(row.get("total_return_count"))
    if total_return_count is not None:
        return total_return_count
    customer_return_count = _safe_number(row.get("customer_return_count")) or 0.0
    courier_return_count = _safe_number(row.get("courier_return_count")) or 0.0
    return customer_return_count + courier_return_count


def _dedupe_missing_cogs_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    deduped: dict[str, dict[str, Any]] = {}
    for row in rows:
        sku = _safe_text(row.get("sku"))
        fsn = _safe_text(row.get("fsn"))
        dedupe_key = sku or (f"fsn:{fsn}" if fsn else f"row:{row.get('_source_index', 0)}")
        if dedupe_key not in deduped:
            deduped[dedupe_key] = row
    return list(deduped.values())


def _sort_missing_cogs_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(
        rows,
        key=lambda row: (
            -_safe_number_or_zero(row.get("ordered_qty")),
            -_row_total_return_count(row),
            _safe_text(row.get("product_title")).lower(),
            _safe_text(row.get("sku")).lower(),
            _safe_text(row.get("fsn")).lower(),
        ),
    )


def load_manual_cogs(cogs_csv_path: str | Path | None = None) -> dict[str, Any]:
    path = _manual_cogs_path(cogs_csv_path)
    if not path.exists():
        return {
            "status": "COGS_FILE_MISSING",
            "message": "Create data/input/flipkart_api_pnl/manual_cogs.csv using data/templates/flipkart_api_cogs_template.csv",
            "cogs_csv": str(path),
            "rows": 0,
            "columns": [],
            "frame": pd.DataFrame(),
        }

    try:
        frame = pd.read_csv(path)
    except Exception as exc:  # pragma: no cover - defensive file guard
        return {
            "status": "ERROR",
            "message": f"Failed to read manual COGS file: {exc.__class__.__name__}",
            "cogs_csv": str(path),
            "rows": 0,
            "columns": [],
            "frame": pd.DataFrame(),
        }

    missing_columns = sorted(REQUIRED_COGS_COLUMNS - set(frame.columns))
    if missing_columns:
        return {
            "status": "VALIDATION_ERROR",
            "message": "Manual COGS file is missing required columns.",
            "missing_columns": missing_columns,
            "cogs_csv": str(path),
            "rows": int(len(frame.index)),
            "columns": list(frame.columns),
            "frame": pd.DataFrame(),
        }

    normalized = frame.copy()
    normalized = _normalize_text_frame(normalized, tuple(REQUIRED_COGS_COLUMNS | OPTIONAL_COGS_COLUMNS))
    normalized = _normalize_numeric_frame(normalized, NUMERIC_COGS_COLUMNS)
    for column in OPTIONAL_COGS_COLUMNS - set(normalized.columns):
        normalized[column] = ""
    normalized["sku"] = normalized["sku"].fillna("").astype(str).map(_safe_text)
    normalized["fsn"] = normalized["fsn"].fillna("").astype(str).map(_safe_text)
    normalized["product_title"] = normalized["product_title"].fillna("").astype(str).map(_safe_text)
    normalized["notes"] = normalized["notes"].fillna("").astype(str).map(_safe_text)
    return {
        "status": "READY",
        "message": "Manual COGS file loaded.",
        "cogs_csv": str(path),
        "rows": int(len(normalized.index)),
        "columns": list(normalized.columns),
        "frame": normalized,
    }


def _load_monthly_summary(monthly_summary_path: str | Path | None) -> tuple[pd.DataFrame, str]:
    path = _monthly_summary_path(monthly_summary_path)
    if not path.exists():
        return pd.DataFrame(), str(path)
    try:
        return pd.read_csv(path), str(path)
    except Exception:
        return pd.DataFrame(), str(path)


def _lookup_cogs_row(row: dict[str, Any], cogs_by_sku: dict[str, dict[str, Any]], cogs_by_fsn: dict[str, dict[str, Any]]) -> tuple[dict[str, Any] | None, str]:
    return _match_manual_cogs_record(row, cogs_by_sku, cogs_by_fsn)


def _gross_selling_price(row: dict[str, Any]) -> float | None:
    selling_price = _safe_number(row.get("selling_price"))
    if selling_price is not None:
        return selling_price
    total_price = _safe_number(row.get("total_price"))
    quantity = _safe_number(row.get("quantity"))
    if total_price is not None and quantity not in (None, 0):
        return total_price / quantity
    return None


def _provisional_action(
    *,
    cogs_status: str,
    denominator_status: str,
    customer_return_risk_level: str,
    courier_return_risk_level: str,
    estimated_gross_margin: float | None,
    estimated_gross_margin_pct: float | None,
    google_demand_status: str,
) -> tuple[str, str]:
    customer_risk = _safe_text(customer_return_risk_level).lower()
    courier_risk = _safe_text(courier_return_risk_level).lower()
    demand_status = _safe_text(google_demand_status).upper()

    if cogs_status == "COGS_PENDING":
        return "Fill COGS First", "COGS is missing, so the cost layer must be filled before any ads or margin decision."
    if "critical" in customer_risk:
        return "Fix Product/Listing/QC First", "Customer return risk is critical, so product quality and listing review come first."
    if "high" in customer_risk:
        return "Review Product/Listing Before Ads", "Customer return risk is high, so review product and listing quality before spending on ads."
    if "high" in courier_risk and all(token not in customer_risk for token in ("critical", "high")):
        return "Check Logistics/RTO; Test Carefully", "Courier return risk is high while customer risk is not, so check logistics before demand scaling."
    if estimated_gross_margin is not None and estimated_gross_margin < 0:
        return "Do Not Run Ads", "Estimated margin is negative, so ads should stay off."
    if estimated_gross_margin_pct is not None and 0 <= estimated_gross_margin_pct < 0.20 and all(
        token not in customer_risk for token in ("critical", "high")
    ) and "high" not in courier_risk:
        return "Improve Margin Before Ads", "Margin is weak while return risk is low, so improve economics before ads."
    if demand_status in {"", "GOOGLE_DEMAND_PENDING", "GOOGLE_DEMAND_MISSING"}:
        return "Demand Pending; Prepare Ads", "Margin is acceptable, but Google demand is still pending, so prepare inputs instead of scaling."
    if denominator_status != "READY":
        return "Test Carefully", "Denominator coverage is not fully ready, so keep the decision conservative."
    return "Scale Ads", "COGS, denominator, returns, and demand are ready enough for a scale decision."


def _decision_confidence(
    *,
    cogs_status: str,
    denominator_status: str,
    sync_partial: bool,
) -> str:
    if cogs_status != "COGS_READY" or denominator_status == "MISSING_DENOMINATOR":
        return "LOW"
    if sync_partial:
        return "MEDIUM"
    return "HIGH"


def join_cogs_to_monthly_summary(
    monthly_summary_path: str | Path | None = None,
    cogs_csv_path: str | Path | None = None,
) -> dict[str, Any]:
    monthly_frame, monthly_path = _load_monthly_summary(monthly_summary_path)
    if monthly_frame.empty and not Path(monthly_path).exists():
        return {
            "status": "ERROR",
            "message": f"Monthly summary file not found: {monthly_path}",
            "input_monthly_summary": monthly_path,
            "cogs_csv": str(_manual_cogs_path(cogs_csv_path)),
            "rows": 0,
            "cogs_ready_count": 0,
            "cogs_pending_count": 0,
            "cogs_invalid_count": 0,
            "margin_ready_count": 0,
            "output_paths": {},
            "warnings": [],
        }

    cogs_load = load_manual_cogs(cogs_csv_path)
    if cogs_load["status"] in {"COGS_FILE_MISSING", "VALIDATION_ERROR", "ERROR"}:
        return {
            "status": cogs_load["status"],
            "message": cogs_load["message"],
            "input_monthly_summary": monthly_path,
            "cogs_csv": cogs_load["cogs_csv"],
            "rows": 0,
            "cogs_ready_count": 0,
            "cogs_pending_count": 0,
            "cogs_invalid_count": 0,
            "margin_ready_count": 0,
            "output_paths": {},
            "warnings": [],
            "missing_columns": cogs_load.get("missing_columns", []),
        }

    cogs_frame: pd.DataFrame = cogs_load["frame"].copy()
    monthly_frame = monthly_frame.copy()
    if monthly_frame.empty:
        monthly_frame = pd.DataFrame(columns=list(cogs_frame.columns))

    run_summary_path = Path(monthly_path).with_name("api_monthly_sync_run_summary.json")
    sync_partial = True
    if run_summary_path.exists():
        try:
            run_summary = json.loads(run_summary_path.read_text(encoding="utf-8"))
            sync_partial = "PARTIAL" in _safe_text(run_summary.get("completeness_status")).upper()
        except Exception:
            sync_partial = True

    cogs_by_sku: dict[str, dict[str, Any]] = {}
    cogs_by_fsn: dict[str, dict[str, Any]] = {}
    cogs_by_sku, cogs_by_fsn = _manual_cogs_match_maps(cogs_frame)
    diagnostics = build_cogs_join_diagnostics(monthly_frame, cogs_frame)

    joined_rows: list[dict[str, Any]] = []
    cogs_ready_count = 0
    cogs_pending_count = 0
    cogs_invalid_count = 0
    margin_ready_count = 0
    warnings: list[str] = []

    for row in monthly_frame.to_dict("records"):
        matched_row, match_key = _lookup_cogs_row(row, cogs_by_sku, cogs_by_fsn)
        cogs_value = _safe_number(matched_row.get("cogs")) if matched_row else None
        gst_rate = _safe_number(matched_row.get("gst_rate")) if matched_row else None
        packaging_cost = _safe_number(matched_row.get("packaging_cost")) if matched_row else None
        handling_cost = _safe_number(matched_row.get("handling_cost")) if matched_row else None
        if matched_row is None:
            cogs_status = "COGS_PENDING"
            cogs_pending_count += 1
        elif cogs_value is None:
            cogs_status = "COGS_INVALID"
            cogs_invalid_count += 1
        else:
            cogs_status = "COGS_READY"
            cogs_ready_count += 1

        estimated_unit_cost = None
        if cogs_status == "COGS_READY":
            estimated_unit_cost = round(
                _safe_number_or_zero(cogs_value)
                + _safe_number_or_zero(packaging_cost)
                + _safe_number_or_zero(handling_cost),
                6,
            )

        gross_selling_price = _gross_selling_price(row)
        estimated_gross_margin = None
        estimated_gross_margin_pct = None
        if estimated_unit_cost is not None and gross_selling_price is not None:
            estimated_gross_margin = round(gross_selling_price - estimated_unit_cost, 6)
            if gross_selling_price > 0:
                estimated_gross_margin_pct = round(estimated_gross_margin / gross_selling_price, 6)
            margin_ready_count += 1

        denominator_status = _safe_text(row.get("denominator_status")).upper() or "MISSING_DENOMINATOR"
        decision_confidence = _decision_confidence(
            cogs_status=cogs_status,
            denominator_status=denominator_status,
            sync_partial=sync_partial,
        )
        google_demand_status = _safe_text(row.get("google_demand_status")).upper() or "GOOGLE_DEMAND_PENDING"
        customer_risk = _safe_text(row.get("customer_return_risk_level"))
        courier_risk = _safe_text(row.get("courier_return_risk_level"))
        provisional_action, action_reason = _provisional_action(
            cogs_status=cogs_status,
            denominator_status=denominator_status,
            customer_return_risk_level=customer_risk,
            courier_return_risk_level=courier_risk,
            estimated_gross_margin=estimated_gross_margin,
            estimated_gross_margin_pct=estimated_gross_margin_pct,
            google_demand_status=google_demand_status,
        )

        joined_rows.append(
            {
                **row,
                "cogs": cogs_value,
                "gst_rate": gst_rate,
                "packaging_cost": packaging_cost,
                "handling_cost": handling_cost,
                "estimated_unit_cost": estimated_unit_cost,
                "cogs_match_key": match_key,
                "cogs_status": cogs_status,
                "gross_selling_price": gross_selling_price,
                "estimated_gross_margin": estimated_gross_margin,
                "estimated_gross_margin_pct": estimated_gross_margin_pct,
                "profit_readiness": (
                    "READY_FOR_MARGIN_CHECK"
                    if cogs_status == "COGS_READY" and gross_selling_price is not None
                    else "PRICE_MISSING"
                    if cogs_status == "COGS_READY"
                    else "FILL_COGS_FIRST"
                    if cogs_status == "COGS_PENDING"
                    else "FIX_COGS_VALUE"
                ),
                "cogs_action": (
                    "Margin Ready"
                    if cogs_status == "COGS_READY" and gross_selling_price is not None
                    else "Check Price Missing"
                    if cogs_status == "COGS_READY"
                    else "Fill COGS First"
                    if cogs_status == "COGS_PENDING"
                    else "Fix COGS Value"
                ),
                "provisional_action": provisional_action,
                "action_reason": action_reason,
                "decision_confidence": decision_confidence,
            }
        )

    joined_columns = list(monthly_frame.columns) + [
        "cogs",
        "gst_rate",
        "packaging_cost",
        "handling_cost",
        "estimated_unit_cost",
        "cogs_match_key",
        "cogs_status",
        "gross_selling_price",
        "estimated_gross_margin",
        "estimated_gross_margin_pct",
        "profit_readiness",
        "cogs_action",
        "provisional_action",
        "action_reason",
        "decision_confidence",
    ]
    joined_frame = pd.DataFrame(joined_rows, columns=joined_columns)
    output_dir = load_config().output_dir
    output_dir.mkdir(parents=True, exist_ok=True)
    summary_output_path = output_dir / MONTHLY_SUMMARY_WITH_COGS_FILENAME
    json_output_path = output_dir / COGS_JOIN_SUMMARY_FILENAME

    joined_frame.to_csv(summary_output_path, index=False)

    summary_payload = {
        "status": "SUCCESS_WITH_WARNINGS" if warnings else "SUCCESS",
        "input_monthly_summary": monthly_path,
        "cogs_csv": cogs_load["cogs_csv"],
        "rows": int(len(joined_frame.index)),
        "cogs_ready_count": cogs_ready_count,
        "cogs_pending_count": cogs_pending_count,
        "cogs_invalid_count": cogs_invalid_count,
        "margin_ready_count": margin_ready_count,
        "cogs_join_diagnostics": diagnostics,
        "output_paths": {
            "monthly_summary_with_cogs": str(summary_output_path),
            "cogs_join_summary": str(json_output_path),
        },
        "warnings": warnings,
        "generated_at": utc_now(),
    }
    json_output_path.write_text(json.dumps(summary_payload, indent=2, sort_keys=True), encoding="utf-8")
    return summary_payload


def run_cogs_join(
    monthly_summary_path: str | Path | None = None,
    cogs_csv_path: str | Path | None = None,
) -> dict[str, Any]:
    return join_cogs_to_monthly_summary(monthly_summary_path=monthly_summary_path, cogs_csv_path=cogs_csv_path)
