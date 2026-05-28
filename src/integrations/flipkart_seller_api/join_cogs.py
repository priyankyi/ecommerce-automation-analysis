"""CLI runner for the isolated Flipkart API monthly COGS join."""

from __future__ import annotations

import argparse
import json

from .cogs_join import run_cogs_join


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Join manual COGS into the isolated Flipkart API monthly summary.")
    parser.add_argument("--cogs-csv", default="data/input/flipkart_api_pnl/manual_cogs.csv")
    parser.add_argument("--monthly-summary", default="data/output/flipkart_api_pnl/api_monthly_fsn_sku_summary.csv")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    report = run_cogs_join(monthly_summary_path=args.monthly_summary, cogs_csv_path=args.cogs_csv)
    status = report.get("status") or "ERROR"
    cli_status = "API_COGS_JOIN_READY" if status in {"SUCCESS", "SUCCESS_WITH_WARNINGS"} else status
    output_paths = report.get("output_paths") or {}
    payload = {
        "status": cli_status,
        "input_monthly_summary": report.get("input_monthly_summary") or args.monthly_summary,
        "cogs_csv": report.get("cogs_csv") or args.cogs_csv,
        "rows": report.get("rows") or 0,
        "cogs_ready_count": report.get("cogs_ready_count") or 0,
        "cogs_pending_count": report.get("cogs_pending_count") or 0,
        "cogs_invalid_count": report.get("cogs_invalid_count") or 0,
        "margin_ready_count": report.get("margin_ready_count") or 0,
        "output_paths": output_paths,
        "files_changed": [path for path in output_paths.values() if path],
        "warnings": report.get("warnings") or [],
        "cogs_join_diagnostics": report.get("cogs_join_diagnostics") or {},
    }
    if report.get("message"):
        payload["message"] = report["message"]
    if report.get("missing_columns"):
        payload["missing_columns"] = report["missing_columns"]
    print(json.dumps(payload, indent=2, sort_keys=True))
    return 0 if cli_status != "ERROR" else 1


if __name__ == "__main__":
    raise SystemExit(main())
