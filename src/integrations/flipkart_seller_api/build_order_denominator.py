"""CLI runner for the isolated Flipkart API order denominator build."""

from __future__ import annotations

import argparse
import json

from .order_denominator import build_order_denominator_summary


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build isolated Flipkart API order denominator outputs.")
    parser.add_argument("--date-from", required=True)
    parser.add_argument("--date-to", required=True)
    parser.add_argument("--lookback-days", type=int, default=0)
    parser.add_argument("--max-pages", type=int, default=10)
    parser.add_argument("--page-size", type=int, default=20)
    parser.add_argument("--max-skus", type=int, default=20)
    parser.add_argument("--test-sku")
    parser.add_argument("--sku-list-csv")
    parser.add_argument("--mode", default="standard", choices=["standard", "wider", "sku-targeted"])
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    report = build_order_denominator_summary(
        date_from=args.date_from,
        date_to=args.date_to,
        lookback_days=args.lookback_days,
        max_pages=args.max_pages,
        page_size=args.page_size,
        max_skus=args.max_skus,
        mode=args.mode,
        test_sku=args.test_sku,
        sku_list_csv=args.sku_list_csv,
    )
    payload = {
        "status": report.get("status") or "ERROR",
        "date_from": report.get("date_from") or "",
        "date_to": report.get("date_to") or "",
        "mode": report.get("mode") or args.mode,
        "lookback_days": report.get("lookback_days") or args.lookback_days,
        "max_skus": args.max_skus,
        "order_item_rows": report.get("order_item_rows") or 0,
        "wider_mode_order_rows": report.get("wider_mode_order_rows") or 0,
        "sku_targeted_order_rows": report.get("sku_targeted_order_rows") or 0,
        "summary_rows": report.get("summary_rows") or 0,
        "sku_found_count": report.get("sku_found_count") or 0,
        "fsn_found_count": report.get("fsn_found_count") or 0,
        "denominator_status": report.get("denominator_status") or "MISSING_DENOMINATOR",
        "target_sku_count": report.get("target_sku_count") or 0,
        "sku_targeted_diagnostic": report.get("sku_targeted_diagnostic") or {},
        "search_variant": report.get("search_variant") or {},
        "output_paths": report.get("output_paths") or {},
        "warnings": report.get("warnings") or [],
    }
    print(json.dumps(payload, indent=2, sort_keys=True))
    return 0 if payload["status"] != "ERROR" else 1


if __name__ == "__main__":
    raise SystemExit(main())
