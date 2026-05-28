"""Optional Google Sheets export for the isolated API P&L app."""

from __future__ import annotations

import json
from typing import Any

from .config import OLD_MASTER_SKU_DATABASE_ID, load_config


TAB_NAMES = [
    "FK_API_HEALTH_CHECK",
    "FK_API_ORDER_ITEMS",
    "FK_API_RETURNS",
    "FK_API_RETURN_FSN_SUMMARY",
    "FK_API_LISTINGS",
    "FK_API_REPORTS_ACCESS",
    "FK_API_PNL_LEDGER",
    "FK_API_RECONCILIATION",
]


def export_enabled() -> dict[str, Any]:
    config = load_config()
    if not config.spreadsheet_id:
        return {"status": "DISABLED", "message": "Set FLIPKART_API_PNL_SPREADSHEET_ID to enable optional export.", "tabs": TAB_NAMES}
    if config.spreadsheet_id == OLD_MASTER_SKU_DATABASE_ID:
        return {"status": "CONFIG_ERROR", "message": "Refusing to export to the existing MASTER_SKU_DATABASE spreadsheet.", "tabs": TAB_NAMES}
    return {"status": "READY", "message": "Optional export can be wired to this separate spreadsheet.", "tabs": TAB_NAMES}


def export_to_google_sheets() -> dict[str, Any]:
    status = export_enabled()
    if status["status"] != "READY":
        return status
    return {
        "status": "NOT_IMPLEMENTED",
        "message": "MVP skeleton keeps Google Sheets export disabled until explicitly wired.",
        "tabs": TAB_NAMES,
    }


if __name__ == "__main__":
    print(json.dumps(export_to_google_sheets(), indent=2))

