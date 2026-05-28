"""Return intelligence helpers for the isolated API app."""

from __future__ import annotations

import csv
import json
from collections import Counter
from pathlib import Path
from typing import Any

from .client import FlipkartApiClient
from .config import load_config
from .db import connect, json_hash, upsert, utc_now
from .orders import fetch_shipments_by_sku_date_range


COMMENT_FIELDS = [
    "comments",
    "buyerComments",
    "customerComments",
    "customer_comment",
    "returnReason",
    "returnSubReason",
    "remarks",
    "notes",
    "description",
]


def _pick(payload: dict[str, Any], *names: str) -> Any:
    for name in names:
        if name in payload:
            return payload.get(name)
    return None


def detect_comment_fields(payload: dict[str, Any]) -> dict[str, Any]:
    available = [field for field in COMMENT_FIELDS if field in payload]
    return {
        "available_fields": available,
        "customer_comment_available": any(field in available for field in ("comments", "buyerComments", "customerComments", "customer_comment", "remarks", "notes", "description")),
    }


def fetch_returns_by_date_range(source: str, date_from: str | None, date_to: str | None, max_results: int = 5) -> dict[str, Any]:
    client = FlipkartApiClient()
    result = client.get(
        "/sellers/v2/returns",
        params={"source": source, "fromDate": date_from, "toDate": date_to, "pageSize": max(1, min(25, max_results))},
    )
    _cache_returns(source, result.get("data"))
    return result


def fetch_shipments_by_sku(sku: str, date_from: str | None = None, date_to: str | None = None, states: str | None = None, type: str | None = None) -> dict[str, Any]:
    return fetch_shipments_by_sku_date_range(sku=sku, date_from=date_from, date_to=date_to, max_pages=1)


def build_fsn_sku_order_denominator(
    fsn: str | None = None,
    sku: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
) -> dict[str, Any]:
    where = []
    params: list[Any] = []
    if fsn:
        where.append("fsn = ?")
        params.append(fsn)
    if sku:
        where.append("sku = ?")
        params.append(sku)
    if date_from:
        where.append("order_date >= ?")
        params.append(date_from)
    if date_to:
        where.append("order_date <= ?")
        params.append(date_to)
    sql = "SELECT COUNT(DISTINCT order_item_id) AS count FROM api_order_items"
    if where:
        sql += " WHERE " + " AND ".join(where)
    with connect() as conn:
        row = conn.execute(sql, params).fetchone()
    return {"status": "READY", "order_item_count": int(row["count"] or 0)}


def calculate_return_rates_for_fsn_sku(
    fsn: str | None = None,
    sku: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
) -> dict[str, Any]:
    denominator = build_fsn_sku_order_denominator(fsn, sku, date_from, date_to)["order_item_count"]
    where = []
    params: list[Any] = []
    if fsn:
        where.append("fsn = ?")
        params.append(fsn)
    if sku:
        where.append("sku = ?")
        params.append(sku)
    if date_from:
        where.append("created_at >= ?")
        params.append(date_from)
    if date_to:
        where.append("created_at <= ?")
        params.append(date_to)
    sql = "SELECT return_source, return_reason, available_comment_fields_json FROM api_returns"
    if where:
        sql += " WHERE " + " AND ".join(where)
    with connect() as conn:
        rows = [dict(row) for row in conn.execute(sql, params).fetchall()]

    customer = [row for row in rows if row.get("return_source") == "customer_return"]
    courier = [row for row in rows if row.get("return_source") == "courier_return"]
    comment_available = any(row.get("available_comment_fields_json") not in (None, "[]", "{}") for row in rows)
    summary = {
        "fsn": fsn or "",
        "sku": sku or "",
        "date_from": date_from or "",
        "date_to": date_to or "",
        "order_item_count": denominator,
        "customer_return_count": len(customer),
        "courier_return_count": len(courier),
        "total_return_count": len(rows),
        "customer_return_rate": round(len(customer) / denominator, 6) if denominator else 0,
        "courier_return_rate": round(len(courier) / denominator, 6) if denominator else 0,
        "total_return_rate": round(len(rows) / denominator, 6) if denominator else 0,
        "top_customer_return_reason": _top_reason(customer),
        "top_courier_return_reason": _top_reason(courier),
        "comment_field_available": 1 if comment_available else 0,
        "calculated_at": utc_now(),
    }
    upsert("api_return_fsn_summary", summary, ["fsn", "sku", "date_from", "date_to"])
    _write_summary_csv()
    return {"status": "READY", "summary": summary}


def _top_reason(rows: list[dict[str, Any]]) -> str:
    counts = Counter(str(row.get("return_reason") or "") for row in rows if row.get("return_reason"))
    return counts.most_common(1)[0][0] if counts else ""


def _cache_returns(source: str, payload: Any) -> None:
    items = payload if isinstance(payload, list) else []
    if isinstance(payload, dict):
        items = payload.get("returns") or payload.get("items") or [payload]
    for item in items:
        if not isinstance(item, dict):
            continue
        detected = detect_comment_fields(item)
        return_id = str(_pick(item, "returnId", "return_id", "id") or "")
        if not return_id:
            continue
        row = {
            "return_id": return_id,
            "order_item_id": _pick(item, "orderItemId", "order_item_id"),
            "order_id": _pick(item, "orderId", "order_id"),
            "fsn": _pick(item, "fsn"),
            "sku": _pick(item, "sku"),
            "return_source": source,
            "return_type": _pick(item, "returnType", "type"),
            "return_status": _pick(item, "returnStatus", "status"),
            "return_reason": _pick(item, "returnReason", "reason"),
            "return_sub_reason": _pick(item, "returnSubReason", "subReason"),
            "customer_comment": _pick(item, "comments", "buyerComments", "customerComments", "customer_comment", "remarks", "notes", "description"),
            "available_comment_fields_json": json.dumps(detected["available_fields"]),
            "tracking_id": _pick(item, "trackingId"),
            "created_at": _pick(item, "createdAt", "created_at"),
            "modified_at": _pick(item, "modifiedAt", "modified_at"),
            "completed_at": _pick(item, "completedAt", "completed_at"),
            "cancelled_at": _pick(item, "cancelledAt", "cancelled_at"),
            "fetched_at": utc_now(),
            "raw_json_hash": json_hash(item),
        }
        upsert("api_returns", row, ["return_id"])


def _write_summary_csv() -> Path:
    config = load_config()
    config.output_dir.mkdir(parents=True, exist_ok=True)
    path = config.output_dir / "api_return_fsn_summary.csv"
    with connect() as conn:
        rows = [dict(row) for row in conn.execute("SELECT * FROM api_return_fsn_summary").fetchall()]
    if rows:
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    return path
