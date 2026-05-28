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
        status = "API_MONTHLY_SYNC_SEMANTICS_READY"
    pagination = report.get("pagination_diagnostics") or {}
    join = report.get("join_diagnostics") or {}
    denominator_metrics = report.get("denominator_metrics") or {
        "summary_rows": report.get("summary_rows") or 0,
        "ready_denominator_summary_rows": report.get("ready_denominator_summary_rows") or 0,
        "partial_denominator_summary_rows": report.get("partial_denominator_summary_rows") or 0,
        "missing_denominator_summary_rows": report.get("missing_denominator_summary_rows") or report.get("missing_denominator_rows") or 0,
        "customer_return_rate_populated_count": report.get("customer_return_rate_populated_count") or 0,
        "courier_return_rate_populated_count": report.get("courier_return_rate_populated_count") or 0,
        "denominator_status_distribution": report.get("denominator_status_distribution") or {},
    }
    output_paths = report.get("output_paths") or {}
    files_changed = [path for path in output_paths.values() if path]
    return_event_view = report.get("return_event_view") or {}
    sales_cohort_view = report.get("sales_cohort_view") or {}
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
        "return_event_rows": report.get("return_event_rows") or 0,
        "return_event_summary_rows": report.get("return_event_summary_rows") or 0,
        "sales_cohort_order_rows": report.get("sales_cohort_order_rows") or 0,
        "sales_cohort_summary_rows": report.get("sales_cohort_summary_rows") or 0,
        "customer_return_rate_populated_count": report.get("customer_return_rate_populated_count") or 0,
        "courier_return_rate_populated_count": report.get("courier_return_rate_populated_count") or 0,
        "missing_denominator_summary_rows": report.get("missing_denominator_summary_rows") or report.get("missing_denominator_rows") or 0,
        "denominator_metrics": denominator_metrics,
        "return_event_view": {
            "rows": return_event_view.get("rows") or 0,
            "summary_rows": return_event_view.get("summary_rows") or 0,
            "comments_count": return_event_view.get("comments_count") or 0,
            "customer_return_rows": return_event_view.get("customer_return_rows") or 0,
            "courier_return_rows": return_event_view.get("courier_return_rows") or 0,
        },
        "sales_cohort_view": {
            "order_rows": sales_cohort_view.get("order_rows") or 0,
            "summary_rows": sales_cohort_view.get("summary_rows") or 0,
            "customer_return_rate_populated_count": sales_cohort_view.get("customer_return_rate_populated_count") or 0,
            "courier_return_rate_populated_count": sales_cohort_view.get("courier_return_rate_populated_count") or 0,
        },
        "pagination_diagnostics": {
            "order_endpoint": pagination.get("order_endpoint") or "",
            "customer_return_endpoint": pagination.get("customer_return_endpoint") or "",
            "courier_return_endpoint": pagination.get("courier_return_endpoint") or "",
            "order_pages_fetched": pagination.get("order_pages_fetched") or 0,
            "customer_return_pages_fetched": pagination.get("customer_return_pages_fetched") or 0,
            "courier_return_pages_fetched": pagination.get("courier_return_pages_fetched") or 0,
            "order_rows_fetched": pagination.get("order_rows_fetched") or 0,
            "customer_return_rows_fetched": pagination.get("customer_return_rows_fetched") or 0,
            "courier_return_rows_fetched": pagination.get("courier_return_rows_fetched") or 0,
            "order_has_more_seen": bool(pagination.get("order_has_more_seen")),
            "customer_return_has_more_seen": bool(pagination.get("customer_return_has_more_seen")),
            "courier_return_has_more_seen": bool(pagination.get("courier_return_has_more_seen")),
            "order_next_url_seen": bool(pagination.get("order_next_url_seen")),
            "customer_return_next_url_seen": bool(pagination.get("customer_return_next_url_seen")),
            "courier_return_next_url_seen": bool(pagination.get("courier_return_next_url_seen")),
            "order_last_http_status": pagination.get("order_last_http_status"),
            "customer_return_last_http_status": pagination.get("customer_return_last_http_status"),
            "courier_return_last_http_status": pagination.get("courier_return_last_http_status"),
            "order_last_safe_error": pagination.get("order_last_safe_error") or "",
            "customer_return_last_safe_error": pagination.get("customer_return_last_safe_error") or "",
            "courier_return_last_safe_error": pagination.get("courier_return_last_safe_error") or "",
            "order_pagination_stop_reason": report.get("order_pagination_stop_reason") or "",
            "customer_return_pagination_stop_reason": report.get("customer_return_pagination_stop_reason") or "",
            "courier_return_pagination_stop_reason": report.get("courier_return_pagination_stop_reason") or "",
            "return_cap_reached_any": bool(report.get("return_cap_reached_any")),
        },
        "join_diagnostics": join,
        "join_cache": report.get("join_cache") or {},
        "order_pagination_stop_reason": report.get("order_pagination_stop_reason") or "",
        "customer_return_pagination_stop_reason": report.get("customer_return_pagination_stop_reason") or "",
        "courier_return_pagination_stop_reason": report.get("courier_return_pagination_stop_reason") or "",
        "order_last_http_status": report.get("order_last_http_status"),
        "customer_return_last_http_status": report.get("customer_return_last_http_status"),
        "courier_return_last_http_status": report.get("courier_return_last_http_status"),
        "order_last_safe_error": report.get("order_last_safe_error") or "",
        "customer_return_last_safe_error": report.get("customer_return_last_safe_error") or "",
        "courier_return_last_safe_error": report.get("courier_return_last_safe_error") or "",
        "return_cap_reached_any": bool(report.get("return_cap_reached_any")),
        "distinct_order_item_join_required": report.get("distinct_order_item_join_required") or 0,
        "distinct_order_item_join_completed": report.get("distinct_order_item_join_completed") or 0,
        "completeness_status": report.get("completeness_status") or "PARTIAL_UNKNOWN",
        "semantic_warning": report.get("semantic_warning")
        or "Return Event View and Sales Cohort View answer different business questions.",
        "files_changed": files_changed,
        "validation": {
            "monthly_sync": "PASS" if status != "ERROR" else "FAIL",
        },
        "next_step": "After semantic split is verified, add internal COGS/manual cost join.",
        "safety_caps": report.get("safety_caps") or {},
        "output_paths": report.get("output_paths") or {},
        "warnings": report.get("warnings") or [],
    }
    print(json.dumps(payload, indent=2, sort_keys=True))
    return 0 if payload["status"] != "ERROR" else 1


if __name__ == "__main__":
    raise SystemExit(main())
