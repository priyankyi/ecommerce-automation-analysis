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
    parser.add_argument("--max-join-lookups", type=int, default=10)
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
    )
    payload = {
        "status": "ERROR" if report.get("status") == "ERROR" else report.get("status") or "ERROR",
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
        "output_paths": report.get("output_paths") or {},
        "warnings": report.get("warnings") or [],
    }
    print(json.dumps(payload, indent=2, sort_keys=True))
    return 0 if payload["status"] != "ERROR" else 1


if __name__ == "__main__":
    raise SystemExit(main())
