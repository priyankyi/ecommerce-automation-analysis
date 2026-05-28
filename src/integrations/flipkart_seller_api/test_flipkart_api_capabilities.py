"""Low-volume capability audit for the isolated Flipkart Seller API app."""

from __future__ import annotations

import argparse
import json
from typing import Any

from .config import load_config
from .db import init_db
from .listings import get_listing_by_sku, search_listings_limited
from .orders import lookup_order_item
from .reports import run_reports_access_test
from .return_intelligence import detect_comment_fields, fetch_returns_by_date_range
from .token_manager import token_health_check


def _schema_only(payload: Any) -> dict[str, Any]:
    if isinstance(payload, dict):
        return {key: type(value).__name__ for key, value in payload.items()}
    if isinstance(payload, list) and payload and isinstance(payload[0], dict):
        return {key: type(value).__name__ for key, value in payload[0].items()}
    return {}


def _first_item(payload: Any) -> dict[str, Any]:
    if isinstance(payload, dict):
        items = payload.get("returns") or payload.get("items")
        if isinstance(items, list) and items and isinstance(items[0], dict):
            return items[0]
        return payload
    if isinstance(payload, list) and payload and isinstance(payload[0], dict):
        return payload[0]
    return {}


def run_audit(args: argparse.Namespace) -> dict[str, Any]:
    init_db()
    config = load_config()
    validation = config.validate()
    token = token_health_check()
    warnings: list[str] = []

    if validation["status"] != "READY":
        return _base("ERROR", token, warnings + [validation["message"]])
    if token["status"] == "NEEDS_CREDENTIALS":
        return _base("NEEDS_CREDENTIALS", token, warnings + ["Credentials are missing. Rotate the exposed secret before setting fresh local credentials."])
    if token["status"] != "READY":
        return _base("ERROR", token, warnings + [token.get("message", "Token check failed.")])

    returns_customer = fetch_returns_by_date_range("customer_return", args.date_from, args.date_to, 1)
    returns_courier = fetch_returns_by_date_range("courier_return", args.date_from, args.date_to, 1)
    shipment_lookup = lookup_order_item(args.test_order_item_id) if args.test_order_item_id else {"status": "SKIPPED", "message": "Supply --test-order-item-id for lookup probe."}
    listing_lookup = get_listing_by_sku(args.test_sku) if args.test_sku else search_listings_limited(args.max_results)
    reports = run_reports_access_test(args.date_from, args.date_to) if args.include_reports else {"status": "SKIPPED", "message": "Reports probe requires --include-reports."}

    sample = _first_item(returns_customer.get("data")) or _first_item(returns_courier.get("data"))
    comment_detection = detect_comment_fields(sample)
    schema = _schema_only(sample)
    output_path = config.output_dir / "flipkart_return_payload_schema.json"
    config.output_dir.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps({"schema": schema, "comment_field_detection": comment_detection}, indent=2), encoding="utf-8")

    safe_live_ops = returns_customer.get("status") == "READY" or returns_courier.get("status") == "READY" or listing_lookup.get("status") == "READY"
    safe_pnl = args.include_reports and isinstance(reports.get("reports"), dict) and any(
        item.get("access_status") == "ACCESS_OK" for item in reports["reports"].values()
    )
    status = "READY" if safe_live_ops and (not args.include_reports or safe_pnl) else "PARTIAL_READY"
    return {
        "status": status,
        "token": token,
        "returns_customer": _safe_result(returns_customer),
        "returns_courier": _safe_result(returns_courier),
        "shipment_lookup": _safe_result(shipment_lookup),
        "listing_lookup": _safe_result(listing_lookup),
        "reports": _safe_result(reports),
        "comment_field_detection": comment_detection,
        "safe_to_build_pnl": bool(safe_pnl),
        "safe_to_build_live_ops": bool(safe_live_ops),
        "warnings": warnings,
    }


def _safe_result(result: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in result.items() if key not in {"data", "access_token"}}


def _base(status: str, token: dict[str, Any], warnings: list[str]) -> dict[str, Any]:
    return {
        "status": status,
        "token": token,
        "returns_customer": {"status": "SKIPPED"},
        "returns_courier": {"status": "SKIPPED"},
        "shipment_lookup": {"status": "SKIPPED"},
        "listing_lookup": {"status": "SKIPPED"},
        "reports": {"status": "SKIPPED"},
        "comment_field_detection": {"available_fields": [], "customer_comment_available": False},
        "safe_to_build_pnl": False,
        "safe_to_build_live_ops": False,
        "warnings": warnings,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Safe Flipkart API capability audit.")
    parser.add_argument("--test-sku")
    parser.add_argument("--test-fsn")
    parser.add_argument("--test-order-item-id")
    parser.add_argument("--test-return-id")
    parser.add_argument("--date-from")
    parser.add_argument("--date-to")
    parser.add_argument("--include-reports", action="store_true")
    parser.add_argument("--max-results", type=int, default=5)
    return parser.parse_args()


def main() -> int:
    print(json.dumps(run_audit(parse_args()), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

