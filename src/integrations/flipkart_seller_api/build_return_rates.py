"""CLI runner for the isolated Flipkart API return-rate build."""

from __future__ import annotations

import argparse
import json

from .return_intelligence import calculate_return_rates_with_denominator


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build isolated Flipkart API return-rate outputs.")
    parser.add_argument("--date-from", required=True)
    parser.add_argument("--date-to", required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    report = calculate_return_rates_with_denominator(date_from=args.date_from, date_to=args.date_to)
    payload = {
        "status": report.get("status") or "ERROR",
        "denominator_status": report.get("denominator_status") or "MISSING_DENOMINATOR",
        "denominator_mode": report.get("denominator_mode") or "",
        "date_from": report.get("date_from") or "",
        "date_to": report.get("date_to") or "",
        "return_rate_summary_rows": report.get("return_rate_summary_rows") or 0,
        "customer_return_rate_populated_count": report.get("customer_return_rate_populated_count") or 0,
        "courier_return_rate_populated_count": report.get("courier_return_rate_populated_count") or 0,
        "return_summary_rows": report.get("return_summary_rows") or 0,
        "denominator_summary_rows": report.get("denominator_summary_rows") or 0,
        "return_sku_count": report.get("return_sku_count") or 0,
        "denominator_sku_count": report.get("denominator_sku_count") or 0,
        "return_fsn_count": report.get("return_fsn_count") or 0,
        "denominator_fsn_count": report.get("denominator_fsn_count") or 0,
        "overlap_sku_count": report.get("overlap_sku_count") or 0,
        "overlap_fsn_count": report.get("overlap_fsn_count") or 0,
        "overlap_before": report.get("overlap_before") or 0,
        "overlap_after": report.get("overlap_after") or 0,
        "missing_denominator_return_rows": report.get("missing_denominator_return_rows") or 0,
        "populated_rate_rows": report.get("populated_rate_rows") or 0,
        "wider_mode_order_rows": report.get("wider_mode_order_rows") or 0,
        "sku_targeted_order_rows": report.get("sku_targeted_order_rows") or 0,
        "output_paths": report.get("output_paths") or {},
        "warnings": report.get("warnings") or [],
    }
    print(json.dumps(payload, indent=2, sort_keys=True))
    return 0 if payload["status"] != "ERROR" else 1


if __name__ == "__main__":
    raise SystemExit(main())
