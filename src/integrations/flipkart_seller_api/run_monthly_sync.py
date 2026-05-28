"""CLI runner for Flipkart API Monthly Sync v1."""

from __future__ import annotations

import argparse
import json

from .monthly_sync import run_monthly_sync_pipeline


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the isolated Flipkart API monthly sync.")
    parser.add_argument("--date-from", required=True)
    parser.add_argument("--date-to", required=True)
    parser.add_argument("--max-order-pages", type=int, default=25)
    parser.add_argument("--max-return-pages", type=int, default=25)
    parser.add_argument("--page-size", type=int, default=20)
    parser.add_argument("--max-join-lookups", type=int, default=100)
    parser.add_argument("--allow-large-sync", action="store_true", default=False)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    report = run_monthly_sync_pipeline(
        date_from=args.date_from,
        date_to=args.date_to,
        max_order_pages=args.max_order_pages,
        max_return_pages=args.max_return_pages,
        page_size=args.page_size,
        max_join_lookups=args.max_join_lookups,
        allow_large_sync=args.allow_large_sync,
    )
    status = report.get("status") or "ERROR"
    if status != "ERROR":
        status = "API_MONTHLY_SYNC_COMPLETENESS_READY"
    payload = {
        "status": status,
        "date_from": report.get("date_from") or args.date_from,
        "date_to": report.get("date_to") or args.date_to,
        "order_rows": report.get("order_rows") or 0,
        "return_rows": report.get("return_rows") or 0,
        "customer_return_rows": report.get("customer_return_rows") or 0,
        "courier_return_rows": report.get("courier_return_rows") or 0,
        "joined_return_rows": report.get("joined_return_rows") or 0,
        "summary_rows": report.get("summary_rows") or 0,
        "customer_return_rate_populated_count": report.get("customer_return_rate_populated_count") or 0,
        "courier_return_rate_populated_count": report.get("courier_return_rate_populated_count") or 0,
        "missing_denominator_rows": report.get("missing_denominator_rows") or 0,
        "pagination_diagnostics": report.get("pagination_diagnostics") or {},
        "join_diagnostics": report.get("join_diagnostics") or {},
        "join_cache": report.get("join_cache") or {},
        "order_pagination_stop_reason": report.get("order_pagination_stop_reason") or "",
        "customer_return_pagination_stop_reason": report.get("customer_return_pagination_stop_reason") or "",
        "courier_return_pagination_stop_reason": report.get("courier_return_pagination_stop_reason") or "",
        "return_cap_reached_any": bool(report.get("return_cap_reached_any")),
        "distinct_order_item_join_required": report.get("distinct_order_item_join_required") or 0,
        "distinct_order_item_join_completed": report.get("distinct_order_item_join_completed") or 0,
        "completeness_status": report.get("completeness_status") or "PARTIAL_UNKNOWN",
        "safety_caps": report.get("safety_caps") or {},
        "output_paths": report.get("output_paths") or {},
        "warnings": report.get("warnings") or [],
    }
    print(json.dumps(payload, indent=2, sort_keys=True))
    return 0 if payload["status"] != "ERROR" else 1


if __name__ == "__main__":
    raise SystemExit(main())
