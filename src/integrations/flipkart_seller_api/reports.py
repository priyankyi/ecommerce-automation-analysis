"""Reports API access probes for the isolated API app."""

from __future__ import annotations

import json
from typing import Any

from .client import FlipkartApiClient
from .config import load_config
from .db import upsert, utc_now


REPORT_TYPES = [
    "profit_loss_report",
    "settled_transaction_ledger",
    "sales_ledger",
    "orders_report",
    "returns_report",
    "gst_returns_report",
    "commission_invoice_report",
    "commission_invoice_transaction_report",
]


def test_report_access(report_type: str, date_from: str | None, date_to: str | None) -> dict[str, Any]:
    result = trigger_report(report_type, date_from, date_to)
    status = "ACCESS_OK" if result.get("http_status") in (200, 201, 202) else "ACCESS_BLOCKED"
    _record_report(report_type, date_from, date_to, result, status)
    return {**result, "access_status": status}


def trigger_report(report_type: str, date_from: str | None, date_to: str | None) -> dict[str, Any]:
    client = FlipkartApiClient()
    return client.post(
        "/sellers/reports/v3/reports",
        json_body={"reportType": report_type, "dateFrom": date_from, "dateTo": date_to},
    )


def get_report_status(report_id: str) -> dict[str, Any]:
    client = FlipkartApiClient()
    return client.get(f"/sellers/reports/v3/reports/{report_id}")


def download_report(report_id: str) -> dict[str, Any]:
    status = get_report_status(report_id)
    data = status.get("data") if isinstance(status.get("data"), dict) else {}
    if not data.get("downloadUrl"):
        return {"status": "ERROR", "message": "No safe download URL is available yet.", "download_url_present": False}
    return {"status": "READY", "message": "Download URL present. MVP does not mass download by default.", "download_url_present": True}


def run_reports_access_test(date_from: str | None, date_to: str | None) -> dict[str, Any]:
    results = {report_type: test_report_access(report_type, date_from, date_to) for report_type in REPORT_TYPES}
    config = load_config()
    config.output_dir.mkdir(parents=True, exist_ok=True)
    output_path = config.output_dir / "flipkart_reports_access_test.json"
    output_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    return {"status": "READY", "reports": results, "output_path": str(output_path)}


def _record_report(report_type: str, date_from: str | None, date_to: str | None, result: dict[str, Any], trigger_status: str) -> None:
    data = result.get("data") if isinstance(result.get("data"), dict) else {}
    report_id = str(data.get("reportId") or f"{report_type}:{date_from}:{date_to}")
    upsert(
        "api_reports",
        {
            "report_id": report_id,
            "report_type": report_type,
            "date_from": date_from,
            "date_to": date_to,
            "trigger_status": trigger_status,
            "report_status": data.get("status"),
            "completed_at": data.get("completedAt"),
            "download_url_present": 1 if data.get("downloadUrl") else 0,
            "downloaded_at": None,
            "local_file_path": None,
            "row_count": None,
            "error_message": result.get("message") if result.get("status") != "READY" else None,
            "fetched_at": utc_now(),
        },
        ["report_id"],
    )

