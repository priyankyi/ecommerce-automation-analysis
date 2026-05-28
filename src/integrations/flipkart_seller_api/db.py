"""SQLite schema and small persistence helpers for the API P&L app."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from .config import load_config


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def json_hash(payload: Any) -> str:
    text = json.dumps(payload, sort_keys=True, default=str, ensure_ascii=True)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def get_db_path() -> Path:
    config = load_config()
    config.db_path.parent.mkdir(parents=True, exist_ok=True)
    return config.db_path


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(get_db_path())
    conn.row_factory = sqlite3.Row
    return conn


SCHEMA = [
    """
    CREATE TABLE IF NOT EXISTS api_sync_log (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        started_at TEXT,
        finished_at TEXT,
        endpoint TEXT,
        method TEXT,
        request_type TEXT,
        date_from TEXT,
        date_to TEXT,
        status TEXT,
        http_status_code INTEGER,
        rows_fetched INTEGER,
        has_more INTEGER,
        next_url TEXT,
        error_code TEXT,
        error_message TEXT,
        retry_count INTEGER,
        duration_seconds REAL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS api_health_check (
        checked_at TEXT PRIMARY KEY,
        token_ok INTEGER,
        returns_access_ok INTEGER,
        shipments_access_ok INTEGER,
        listings_access_ok INTEGER,
        reports_access_ok INTEGER,
        profit_loss_report_access_ok INTEGER,
        settlement_report_access_ok INTEGER,
        last_error TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS api_order_items (
        order_item_id TEXT PRIMARY KEY,
        order_id TEXT,
        shipment_id TEXT,
        fsn TEXT,
        sku TEXT,
        listing_id TEXT,
        product_title TEXT,
        quantity REAL,
        selling_price REAL,
        total_price REAL,
        shipping_charge REAL,
        customer_price REAL,
        flipkart_discount REAL,
        order_status TEXT,
        shipment_status TEXT,
        courier_return TEXT,
        order_date TEXT,
        updated_at TEXT,
        location_id TEXT,
        fetched_at TEXT,
        raw_json_hash TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS api_returns (
        return_id TEXT PRIMARY KEY,
        order_item_id TEXT,
        order_id TEXT,
        fsn TEXT,
        sku TEXT,
        return_source TEXT,
        return_type TEXT,
        return_status TEXT,
        return_reason TEXT,
        return_sub_reason TEXT,
        customer_comment TEXT,
        available_comment_fields_json TEXT,
        tracking_id TEXT,
        created_at TEXT,
        modified_at TEXT,
        completed_at TEXT,
        cancelled_at TEXT,
        fetched_at TEXT,
        raw_json_hash TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS api_listings (
        sku TEXT PRIMARY KEY,
        fsn TEXT,
        listing_id TEXT,
        product_title TEXT,
        listing_status TEXT,
        mrp REAL,
        selling_price REAL,
        stock_count REAL,
        procurement_sla TEXT,
        procurement_type TEXT,
        shipping_charge_local REAL,
        shipping_charge_zonal REAL,
        shipping_charge_national REAL,
        package_length REAL,
        package_breadth REAL,
        package_height REAL,
        package_weight REAL,
        fetched_at TEXT,
        raw_json_hash TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS api_reports (
        report_id TEXT PRIMARY KEY,
        report_type TEXT,
        date_from TEXT,
        date_to TEXT,
        trigger_status TEXT,
        report_status TEXT,
        completed_at TEXT,
        download_url_present INTEGER,
        downloaded_at TEXT,
        local_file_path TEXT,
        row_count INTEGER,
        error_message TEXT,
        fetched_at TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS api_pnl_ledger (
        order_item_id TEXT PRIMARY KEY,
        order_id TEXT,
        fsn TEXT,
        sku TEXT,
        product_title TEXT,
        order_date TEXT,
        settlement_date TEXT,
        gross_sales REAL,
        commission REAL,
        fixed_fee REAL,
        collection_fee REAL,
        shipping_fee REAL,
        reverse_shipping_fee REAL,
        refund_amount REAL,
        claim_amount REAL,
        spf_amount REAL,
        tcs REAL,
        tds REAL,
        gst REAL,
        other_deductions REAL,
        net_settlement REAL,
        cost_price REAL,
        packaging_cost REAL,
        final_profit REAL,
        final_margin REAL,
        pnl_confidence TEXT,
        source_report_type TEXT,
        fetched_at TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS api_return_fsn_summary (
        fsn TEXT,
        sku TEXT,
        date_from TEXT,
        date_to TEXT,
        order_item_count INTEGER,
        customer_return_count INTEGER,
        courier_return_count INTEGER,
        total_return_count INTEGER,
        customer_return_rate REAL,
        courier_return_rate REAL,
        total_return_rate REAL,
        top_customer_return_reason TEXT,
        top_courier_return_reason TEXT,
        comment_field_available INTEGER,
        calculated_at TEXT,
        PRIMARY KEY (fsn, sku, date_from, date_to)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS api_vs_excel_reconciliation (
        order_item_id TEXT PRIMARY KEY,
        fsn TEXT,
        sku TEXT,
        excel_present INTEGER,
        api_present INTEGER,
        excel_net_settlement REAL,
        api_net_settlement REAL,
        difference_amount REAL,
        difference_percent REAL,
        excel_return_status TEXT,
        api_return_status TEXT,
        excel_listing_status TEXT,
        api_listing_status TEXT,
        issue_type TEXT,
        severity TEXT,
        recommended_action TEXT,
        last_checked_at TEXT
    )
    """,
]


def init_db() -> dict[str, Any]:
    with connect() as conn:
        for statement in SCHEMA:
            conn.execute(statement)
        conn.commit()
    return {"status": "READY", "db_path": str(get_db_path()), "tables": list_tables()}


def list_tables() -> list[str]:
    with connect() as conn:
        rows = conn.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").fetchall()
    return [row["name"] for row in rows]


def upsert(table: str, row: dict[str, Any], conflict_columns: Iterable[str]) -> None:
    columns = list(row)
    placeholders = ", ".join("?" for _ in columns)
    assignments = ", ".join(f"{col}=excluded.{col}" for col in columns if col not in conflict_columns)
    conflict = ", ".join(conflict_columns)
    sql = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders}) ON CONFLICT({conflict}) DO UPDATE SET {assignments}"
    with connect() as conn:
        conn.execute(sql, [row[col] for col in columns])
        conn.commit()


def log_request(row: dict[str, Any]) -> None:
    allowed = {
        "started_at", "finished_at", "endpoint", "method", "request_type", "date_from", "date_to", "status",
        "http_status_code", "rows_fetched", "has_more", "next_url", "error_code", "error_message",
        "retry_count", "duration_seconds",
    }
    clean = {key: row.get(key) for key in allowed}
    columns = list(clean)
    with connect() as conn:
        conn.execute(
            f"INSERT INTO api_sync_log ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
            [clean[col] for col in columns],
        )
        conn.commit()


def fetch_recent(table: str, limit: int = 50) -> list[dict[str, Any]]:
    with connect() as conn:
        rows = conn.execute(f"SELECT * FROM {table} LIMIT ?", (limit,)).fetchall()
    return [dict(row) for row in rows]


if __name__ == "__main__":
    print(json.dumps(init_db(), indent=2))

