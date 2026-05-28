"""Low-volume capability audit for the isolated Flipkart Seller API app."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from .config import load_config
from .db import init_db
from .listings import get_listing_by_sku
from .orders import lookup_order_item
from .reports import run_reports_access_test
from .return_intelligence import fetch_returns_by_date_range
from .token_manager import token_health_check


def _sanitize(value: Any) -> Any:
    if isinstance(value, dict):
        clean: dict[str, Any] = {}
        for key, item in value.items():
            if key in {"access_token", "data"}:
                continue
            clean[key] = _sanitize(item)
        return clean
    if isinstance(value, list):
        return [_sanitize(item) for item in value]
    return value


def _extract_items(payload: Any) -> tuple[list[dict[str, Any]], str]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)], "list"
    if not isinstance(payload, dict):
        return [], "none"

    candidate_keys = ["returnItems", "returns", "items", "content", "data", "result"]
    for key in candidate_keys:
        value = payload.get(key)
        if isinstance(value, list):
            items = [item for item in value if isinstance(item, dict)]
            if items:
                return items, key
        if isinstance(value, dict):
            nested_items, nested_path = _extract_items(value)
            if nested_items:
                return nested_items, f"{key}.{nested_path}"

    if any(isinstance(value, dict) for value in payload.values()):
        for key, value in payload.items():
            if isinstance(value, dict):
                nested_items, nested_path = _extract_items(value)
                if nested_items:
                    return nested_items, f"{key}.{nested_path}"
    return [payload], "root"


def _probe_status(http_status: int | None, rows_seen: int) -> str:
    if http_status == 200:
        return "SUCCESS_NO_ROWS" if rows_seen == 0 else "READY"
    if http_status == 401:
        return "AUTH_FAILED"
    if http_status == 403:
        return "ENDPOINT_PERMISSION_DENIED"
    if http_status == 404:
        return "NOT_FOUND"
    if http_status == 422:
        return "INVALID_PARAMETERS"
    if http_status is None:
        return "ERROR"
    return "ERROR"


def _first_item(payload: Any) -> dict[str, Any]:
    items, _ = _extract_items(payload)
    return items[0] if items else {}


def _detect_bool(payload: Any, names: tuple[str, ...]) -> bool:
    if isinstance(payload, dict):
        for key, value in payload.items():
            if key in names:
                if isinstance(value, bool):
                    return value
                if isinstance(value, (int, float)):
                    return bool(value)
                if isinstance(value, str):
                    return value.strip().lower() in {"true", "1", "yes", "y"}
            if isinstance(value, dict) and _detect_bool(value, names):
                return True
    return False


def _detect_comment_fields(sample: dict[str, Any]) -> dict[str, Any]:
    available_comment_fields = [
        field
        for field in [
            "comments",
            "buyerComments",
            "customerComments",
            "remarks",
            "notes",
            "description",
        ]
        if field in sample and sample.get(field) not in (None, "")
    ]
    return_reason_field_found = any(field in sample for field in ("returnReason", "return_reason", "reason"))
    return_sub_reason_field_found = any(field in sample for field in ("returnSubReason", "return_sub_reason", "subReason"))
    order_item_id_field_found = "orderItemId" in sample or "order_item_id" in sample
    sku_field_found = "sku" in sample
    fsn_field_found = "fsn" in sample
    customer_comment_available = bool(available_comment_fields)
    return {
        "customer_comment_available": customer_comment_available,
        "available_comment_fields": available_comment_fields,
        "return_reason_field_found": return_reason_field_found,
        "return_sub_reason_field_found": return_sub_reason_field_found,
        "order_item_id_field_found": order_item_id_field_found,
        "sku_field_found": sku_field_found,
        "fsn_field_found": fsn_field_found,
    }


def _probe_summary(result: dict[str, Any], payload: Any, *, max_results: int) -> dict[str, Any]:
    return_items, _ = _extract_items(payload)
    next_url_present = _detect_bool(payload, ("nextUrl", "next_url", "nextLink", "next_page_url", "downloadUrl"))
    has_more = _detect_bool(payload, ("hasMore", "has_more", "moreAvailable", "more_available")) or next_url_present
    status = _probe_status(result.get("http_status"), len(return_items))
    return {
        "status": status,
        "http_status": result.get("http_status"),
        "rows_seen": len(return_items),
        "has_more": bool(has_more),
        "next_url_present": bool(next_url_present),
        "message": str(result.get("message", ""))[:160],
        "max_results_requested": max_results,
    }


def _safe_result(result: dict[str, Any]) -> dict[str, Any]:
    return _sanitize(result)


def _write_safe_schema(config, sample_payload: Any, comment_detection: dict[str, Any]) -> Path:
    items, payload_path = _extract_items(sample_payload)
    sample_item = items[0] if items else {}
    schema = {
        "payload_path": payload_path,
        "sample_item_fields": sorted(sample_item.keys()),
        "sample_item_field_types": {key: type(value).__name__ for key, value in sample_item.items()},
        "comment_field_detection": comment_detection,
    }
    output_path = config.output_dir / "flipkart_return_payload_schema.json"
    config.output_dir.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(schema, indent=2, sort_keys=True), encoding="utf-8")
    return output_path


def run_audit(args: argparse.Namespace) -> dict[str, Any]:
    init_db()
    config = load_config()
    warnings: list[str] = []
    token = token_health_check()

    if token["status"] == "NEEDS_CREDENTIALS":
        result = _base("NEEDS_CREDENTIALS", token, warnings + [token.get("message", "Credentials are missing.")])
        _write_outputs(config, result, None, {}, save_schema=False)
        return result
    if token["status"] == "AUTH_FAILED":
        result = _base("AUTH_FAILED", token, warnings + [token.get("message", "Authentication failed.")])
        _write_outputs(config, result, None, {}, save_schema=False)
        return result
    if token["status"] not in {"READY"}:
        result = _base("ERROR", token, warnings + [token.get("message", "Token check failed.")])
        _write_outputs(config, result, None, {}, save_schema=False)
        return result

    returns_customer = fetch_returns_by_date_range("customer_return", args.date_from, args.date_to, args.max_results)
    returns_courier = fetch_returns_by_date_range("courier_return", args.date_from, args.date_to, args.max_results)
    listing_lookup = get_listing_by_sku(args.test_sku) if args.test_sku else {"status": "SKIPPED", "message": "Supply --test-sku for listing probe."}
    shipment_lookup = lookup_order_item(args.test_order_item_id) if args.test_order_item_id else {"status": "SKIPPED", "message": "Supply --test-order-item-id for shipment probe."}
    reports = run_reports_access_test(args.date_from, args.date_to) if args.include_reports else {"status": "SKIPPED", "message": "Reports probe requires --include-reports."}

    sample_payload = returns_customer.get("data") or returns_courier.get("data")
    sample_item = _first_item(sample_payload)
    comment_detection = _detect_comment_fields(sample_item)
    output_schema_path = config.output_dir / "flipkart_return_payload_schema.json"

    returns_customer_summary = _probe_summary(returns_customer, returns_customer.get("data"), max_results=args.max_results)
    returns_courier_summary = _probe_summary(returns_courier, returns_courier.get("data"), max_results=args.max_results)

    if not args.test_sku:
        warnings.append("Listing probe skipped because --test-sku was not supplied.")
    if not args.test_order_item_id:
        warnings.append("Shipment probe skipped because --test-order-item-id was not supplied.")
    if not args.include_reports:
        warnings.append("Reports probe skipped; run with --include-reports only after basic probes pass.")
    if not sample_item:
        warnings.append("No return payload sample item was available for schema detection.")

    listing_safe = _safe_result(listing_lookup)
    shipment_safe = _safe_result(shipment_lookup)
    reports_safe = _safe_result(reports)

    safe_live_ops = returns_customer_summary["status"] in {"READY", "SUCCESS_NO_ROWS"} and returns_courier_summary["status"] in {"READY", "SUCCESS_NO_ROWS"}
    safe_return_intelligence = safe_live_ops and comment_detection["customer_comment_available"] and comment_detection["return_reason_field_found"]
    safe_pnl = bool(args.include_reports) and _reports_ready(reports)

    overall_status = _overall_status(token, returns_customer_summary, returns_courier_summary, listing_safe, shipment_safe, reports_safe)
    result = {
        "status": overall_status,
        "token": token,
        "returns_customer": returns_customer_summary,
        "returns_courier": returns_courier_summary,
        "comment_field_detection": comment_detection,
        "listing_lookup": listing_safe,
        "shipment_lookup": shipment_safe,
        "reports": reports_safe,
        "safe_to_build_live_ops": bool(safe_live_ops),
        "safe_to_build_return_intelligence": bool(safe_return_intelligence),
        "safe_to_build_pnl": bool(safe_pnl),
        "warnings": warnings,
        "output_paths": {
            "return_payload_schema": str(output_schema_path),
            "capability_audit": str(config.output_dir / "flipkart_api_capability_audit.json"),
        },
    }
    _write_outputs(config, result, sample_payload, comment_detection, save_schema=_as_bool(args.save_schema))
    return result


def _reports_ready(reports: dict[str, Any]) -> bool:
    report_entries = reports.get("reports")
    if not isinstance(report_entries, dict) or not report_entries:
        return False
    return all(isinstance(item, dict) and item.get("access_status") == "ACCESS_OK" for item in report_entries.values())


def _overall_status(
    token: dict[str, Any],
    returns_customer: dict[str, Any],
    returns_courier: dict[str, Any],
    listing_lookup: dict[str, Any],
    shipment_lookup: dict[str, Any],
    reports: dict[str, Any],
) -> str:
    if token.get("status") == "READY":
        probe_statuses = [returns_customer, returns_courier, listing_lookup, shipment_lookup, reports]
        if any(item.get("status") == "AUTH_FAILED" or item.get("http_status") == 401 for item in probe_statuses if isinstance(item, dict)):
            return "AUTH_FAILED"
        endpoint_blocked = any(item.get("status") in {"ENDPOINT_PERMISSION_DENIED", "NOT_FOUND", "INVALID_PARAMETERS"} for item in probe_statuses if isinstance(item, dict))
        required_ready = all(item.get("status") in {"READY", "SUCCESS_NO_ROWS"} for item in [returns_customer, returns_courier])
        if required_ready and all(item.get("status") in {"READY", "SUCCESS_NO_ROWS", "SKIPPED"} for item in [listing_lookup, shipment_lookup, reports]) and not endpoint_blocked:
            return "READY"
        return "PARTIAL_READY"
    return str(token.get("status") or "ERROR")


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() not in {"false", "0", "no", "off"}


def _write_outputs(config, result: dict[str, Any], sample_payload: Any | None, comment_detection: dict[str, Any], *, save_schema: bool) -> None:
    config.output_dir.mkdir(parents=True, exist_ok=True)
    audit_path = config.output_dir / "flipkart_api_capability_audit.json"
    audit_path.write_text(json.dumps(_sanitize(result), indent=2, sort_keys=True), encoding="utf-8")
    if save_schema and sample_payload is not None:
        _write_safe_schema(config, sample_payload, comment_detection)


def _base(status: str, token: dict[str, Any], warnings: list[str]) -> dict[str, Any]:
    return {
        "status": status,
        "token": token,
        "returns_customer": {"status": "SKIPPED", "http_status": None, "rows_seen": 0, "has_more": False, "next_url_present": False},
        "returns_courier": {"status": "SKIPPED", "http_status": None, "rows_seen": 0, "has_more": False, "next_url_present": False},
        "comment_field_detection": {
            "customer_comment_available": False,
            "available_comment_fields": [],
            "return_reason_field_found": False,
            "return_sub_reason_field_found": False,
            "order_item_id_field_found": False,
            "sku_field_found": False,
            "fsn_field_found": False,
        },
        "listing_lookup": {"status": "SKIPPED"},
        "shipment_lookup": {"status": "SKIPPED"},
        "reports": {"status": "SKIPPED"},
        "safe_to_build_live_ops": False,
        "safe_to_build_return_intelligence": False,
        "safe_to_build_pnl": False,
        "warnings": warnings,
        "output_paths": {},
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Safe Flipkart API capability audit.")
    parser.add_argument("--date-from")
    parser.add_argument("--date-to")
    parser.add_argument("--max-results", type=int, default=5)
    parser.add_argument("--test-sku")
    parser.add_argument("--test-fsn")
    parser.add_argument("--test-order-item-id")
    parser.add_argument("--test-return-id")
    parser.add_argument("--include-reports", action="store_true")
    parser.add_argument("--save-schema", type=str, default="true")
    return parser.parse_args()


def main() -> int:
    report = run_audit(parse_args())
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
