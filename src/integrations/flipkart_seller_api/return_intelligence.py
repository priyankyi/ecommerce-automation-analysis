"""Return intelligence helpers for the isolated API app."""

from __future__ import annotations

import csv
import json
from collections import Counter
from pathlib import Path
from typing import Any

from .client import FlipkartApiClient
from .config import load_config
from .db import connect, upsert, utc_now
from .orders import fetch_shipments_by_sku_date_range, lookup_order_item, lookup_shipment_by_order_item_id


ALLOWED_SOURCES = {"customer_return", "courier_return"}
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

DETAIL_OUTPUT_FILENAME = "api_return_intelligence_detail.csv"
SUMMARY_OUTPUT_FILENAME = "api_return_intelligence_summary.csv"
SUMMARY_JSON_FILENAME = "api_return_intelligence_summary.json"
RETURN_RATE_OUTPUT_FILENAME = "api_return_rate_summary.csv"
RETURN_RATE_JSON_FILENAME = "api_return_rate_summary.json"
OVERLAP_DIAGNOSTIC_JSON_FILENAME = "api_return_rate_overlap_diagnostic.json"
MISSING_DENOMINATOR_CSV_FILENAME = "api_return_rate_missing_denominator.csv"
DENOMINATOR_DETAIL_FILENAME = "api_order_denominator_detail.csv"
DENOMINATOR_SUMMARY_FILENAME = "api_order_denominator_summary.csv"
DENOMINATOR_JSON_FILENAME = "api_order_denominator_summary.json"

SAMPLE_SUMMARY_FILENAME = "api_return_sample_summary.csv"
SAMPLE_JOIN_FILENAME = "api_return_order_item_join_sample.csv"
SAMPLE_SUMMARY_JSON_FILENAME = "api_return_sample_summary.json"

DETAIL_COLUMNS = [
    "return_source",
    "return_id",
    "order_item_id",
    "order_id",
    "sku",
    "fsn",
    "listing_id",
    "product_title",
    "return_reason",
    "return_sub_reason",
    "comments",
    "comments_present",
    "return_status",
    "order_status",
    "shipment_status",
    "created_at",
    "modified_at",
    "fetched_at",
    "join_status",
]

SUMMARY_COLUMNS = [
    "fsn",
    "sku",
    "product_title",
    "customer_return_count",
    "courier_return_count",
    "total_return_count",
    "customer_comment_count",
    "top_customer_return_reason",
    "top_courier_return_reason",
    "top_customer_return_sub_reason",
    "top_courier_return_sub_reason",
    "sample_comment_available",
    "denominator_status",
    "customer_return_rate",
    "courier_return_rate",
    "total_return_rate",
    "date_from",
    "date_to",
    "calculated_at",
]

RETURN_RATE_COLUMNS = [
    "fsn",
    "sku",
    "product_title",
    "order_item_count",
    "customer_return_count",
    "courier_return_count",
    "total_return_count",
    "customer_return_rate",
    "courier_return_rate",
    "total_return_rate",
    "customer_return_risk_level",
    "courier_return_risk_level",
    "total_return_pressure_level",
    "top_customer_return_reason",
    "top_courier_return_reason",
    "sample_comment_available",
    "denominator_status",
    "calculated_at",
]

JOIN_COLUMNS = [
    "order_item_id",
    "order_id",
    "shipment_id",
    "sku",
    "fsn",
    "listing_id",
    "product_title",
    "order_status",
    "shipment_status",
    "courier_return",
]


def _pick(payload: dict[str, Any], *names: str) -> Any:
    for name in names:
        if name in payload:
            return payload.get(name)
    return None


def _safe_text(value: Any) -> str:
    if value in (None, ""):
        return ""
    return str(value).strip()


def _safe_json_load(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None
    return payload if isinstance(payload, dict) else None


def _extract_items(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        items: list[dict[str, Any]] = []
        for item in payload:
            if not isinstance(item, dict):
                continue
            nested = _extract_items(item)
            if nested and nested != [item]:
                items.extend(nested)
            else:
                items.append(item)
        return items
    if not isinstance(payload, dict):
        return []

    candidate_keys = ["returnItems", "returns", "items", "content", "data", "result"]
    for key in candidate_keys:
        value = payload.get(key)
        if isinstance(value, list):
            items = [item for item in value if isinstance(item, dict)]
            if items:
                return items
        if isinstance(value, dict):
            nested = _extract_items(value)
            if nested:
                return nested

    dict_values = [value for value in payload.values() if isinstance(value, dict)]
    for value in dict_values:
        nested = _extract_items(value)
        if nested:
            return nested
    return [payload]


def _detect_comment_fields(payload: dict[str, Any]) -> list[str]:
    return [field for field in COMMENT_FIELDS if field in payload and _safe_text(payload.get(field))]


def detect_comment_fields(payload: dict[str, Any]) -> dict[str, Any]:
    available = _detect_comment_fields(payload)
    return {
        "available_fields": available,
        "customer_comment_available": any(
            field in available for field in ("comments", "buyerComments", "customerComments", "customer_comment", "remarks", "notes", "description")
        ),
    }


def _safe_return_row(source: str, item: dict[str, Any]) -> dict[str, Any] | None:
    return_id = _safe_text(_pick(item, "returnId", "return_id", "id"))
    if not return_id:
        return None
    comments = _safe_text(_pick(item, "comments", "buyerComments", "customerComments", "customer_comment", "remarks", "notes", "description"))
    return {
        "return_source": source,
        "return_id": return_id,
        "order_item_id": _safe_text(_pick(item, "orderItemId", "order_item_id")),
        "order_id": _safe_text(_pick(item, "orderId", "order_id")),
        "return_reason": _safe_text(_pick(item, "returnReason", "reason")),
        "return_sub_reason": _safe_text(_pick(item, "returnSubReason", "subReason")),
        "comments": comments,
        "comments_present": bool(comments),
        "return_status": _safe_text(_pick(item, "returnStatus", "status")),
        "created_at": _safe_text(_pick(item, "createdAt", "created_at")),
        "modified_at": _safe_text(_pick(item, "modifiedAt", "modified_at")),
        "tracking_id": _safe_text(_pick(item, "trackingId", "tracking_id")),
        "fetched_at": utc_now(),
    }


def _cache_return_row(row: dict[str, Any]) -> None:
    available_comment_fields = ["comments"] if _safe_text(row.get("comments")) else []
    upsert(
        "api_returns",
        {
            "return_id": row.get("return_id"),
            "order_item_id": row.get("order_item_id"),
            "order_id": row.get("order_id"),
            "fsn": None,
            "sku": None,
            "return_source": row.get("return_source"),
            "return_type": row.get("return_source"),
            "return_status": row.get("return_status"),
            "return_reason": row.get("return_reason"),
            "return_sub_reason": row.get("return_sub_reason"),
            "customer_comment": row.get("comments"),
            "available_comment_fields_json": json.dumps(available_comment_fields),
            "tracking_id": row.get("tracking_id"),
            "created_at": row.get("created_at"),
            "modified_at": row.get("modified_at"),
            "completed_at": None,
            "cancelled_at": None,
            "fetched_at": row.get("fetched_at"),
        },
        ["return_id"],
    )


def fetch_return_items_by_source(source: str, date_from: str | None, date_to: str | None, max_results: int) -> dict[str, Any]:
    if source not in ALLOWED_SOURCES:
        return {
            "status": "ERROR",
            "http_status": None,
            "source": source,
            "rows": [],
            "data": [],
            "rows_seen": 0,
            "message": "Unsupported return source.",
        }

    client = FlipkartApiClient()
    result = client.get(
        "/sellers/v2/returns",
        params={
            "source": source,
            "fromDate": date_from,
            "toDate": date_to,
            "pageSize": max(1, min(25, max_results)),
        },
    )
    rows = []
    for item in _extract_items(result.get("data"))[: max(1, max_results)]:
        if not isinstance(item, dict):
            continue
        row = _safe_return_row(source, item)
        if not row:
            continue
        rows.append(row)
        _cache_return_row(row)
    return {
        "status": result.get("status", "ERROR"),
        "http_status": result.get("http_status"),
        "source": source,
        "rows": rows,
        "data": rows,
        "rows_seen": len(rows),
        "message": result.get("message", ""),
    }


def fetch_returns_by_date_range(source: str, date_from: str | None, date_to: str | None, max_results: int = 5) -> dict[str, Any]:
    """Compatibility wrapper that returns safe normalized rows only."""

    return fetch_return_items_by_source(source, date_from, date_to, max_results)


def _cached_join_fields(order_item_id: str) -> dict[str, Any]:
    with connect() as conn:
        row = conn.execute(
            """
            SELECT order_item_id, order_id, shipment_id, fsn, sku, listing_id, product_title, order_status, shipment_status, courier_return
            FROM api_order_items
            WHERE order_item_id = ?
            """,
            (order_item_id,),
        ).fetchone()
    return dict(row) if row else {}


def _merge_join_sources(*sources: dict[str, Any]) -> dict[str, Any]:
    merged: dict[str, Any] = {}
    for source in sources:
        for key in JOIN_COLUMNS:
            value = source.get(key)
            if value not in (None, "") and key not in merged:
                merged[key] = value
    return merged


def _safe_join_lookup(order_item_id: str) -> dict[str, Any]:
    cached = _cached_join_fields(order_item_id)
    if all(_safe_text(cached.get(key)) for key in ("sku", "fsn", "listing_id", "product_title", "order_id", "shipment_id")):
        return {
            **{key: _safe_text(cached.get(key)) for key in JOIN_COLUMNS},
            "join_status": "CACHE_HIT",
        }

    order_lookup = lookup_order_item(order_item_id)
    shipment_lookup = lookup_shipment_by_order_item_id(order_item_id)
    order_fields = order_lookup.get("fields") or {}
    shipment_fields = shipment_lookup.get("fields") or {}
    merged = _merge_join_sources(order_fields, shipment_fields)
    join_status = "JOINED" if any(merged.get(key) for key in ("sku", "fsn", "listing_id", "product_title", "order_id", "shipment_id")) else "NOT_FOUND"
    return {
        **{key: _safe_text(merged.get(key)) for key in JOIN_COLUMNS},
        "join_status": join_status,
    }


def join_returns_to_order_items(return_rows: list[dict[str, Any]], max_joins: int) -> list[dict[str, Any]]:
    joined_cache: dict[str, dict[str, Any]] = {}
    joined_rows: list[dict[str, Any]] = []
    join_cap = max(1, max_joins)

    for row in return_rows:
        order_item_id = _safe_text(row.get("order_item_id"))
        joined: dict[str, Any] = {}
        join_status = "MISSING_ORDER_ITEM_ID"

        if order_item_id:
            if order_item_id in joined_cache:
                joined = joined_cache[order_item_id]
                join_status = "CACHE_HIT"
            elif len(joined_cache) < join_cap:
                joined = _safe_join_lookup(order_item_id)
                joined_cache[order_item_id] = joined
                join_status = joined.get("join_status", "JOINED")
            else:
                join_status = "JOIN_LIMIT_REACHED"

        merged = {
            **row,
            "order_id": _safe_text(row.get("order_id")) or _safe_text(joined.get("order_id")),
            "sku": _safe_text(joined.get("sku")),
            "fsn": _safe_text(joined.get("fsn")),
            "listing_id": _safe_text(joined.get("listing_id")),
            "product_title": _safe_text(joined.get("product_title")),
            "order_status": _safe_text(joined.get("order_status")),
            "shipment_status": _safe_text(joined.get("shipment_status")),
            "courier_return": _safe_text(joined.get("courier_return")),
            "join_status": join_status,
        }
        if _safe_text(merged.get("return_id")):
            upsert(
                "api_returns",
                {
                    "return_id": merged.get("return_id"),
                    "order_item_id": merged.get("order_item_id"),
                    "order_id": merged.get("order_id"),
                    "fsn": merged.get("fsn"),
                    "sku": merged.get("sku"),
                    "return_source": merged.get("return_source"),
                    "return_type": merged.get("return_source"),
                    "return_status": merged.get("return_status"),
                    "return_reason": merged.get("return_reason"),
                    "return_sub_reason": merged.get("return_sub_reason"),
                    "customer_comment": merged.get("comments"),
                    "available_comment_fields_json": json.dumps(["comments"]) if _safe_text(merged.get("comments")) else json.dumps([]),
                    "tracking_id": merged.get("tracking_id"),
                    "created_at": merged.get("created_at"),
                    "modified_at": merged.get("modified_at"),
                    "completed_at": None,
                    "cancelled_at": None,
                    "fetched_at": merged.get("fetched_at"),
                },
                ["return_id"],
            )
        joined_rows.append(merged)

    return joined_rows


def _first_non_empty(rows: list[dict[str, Any]], *keys: str) -> str:
    for row in rows:
        for key in keys:
            value = _safe_text(row.get(key))
            if value:
                return value
    return ""


def _top_value(rows: list[dict[str, Any]], key: str) -> str:
    counts = Counter(_safe_text(row.get(key)) for row in rows if _safe_text(row.get(key)))
    return counts.most_common(1)[0][0] if counts else ""


def _safe_int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _safe_float(value: Any) -> float | None:
    if value in (None, ""):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _group_key(row: dict[str, Any]) -> tuple[str, str, str]:
    return (_safe_text(row.get("fsn")), _safe_text(row.get("sku")), _safe_text(row.get("product_title")))


def _build_summary_rows(detail_rows: list[dict[str, Any]], date_from: str | None, date_to: str | None) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    for row in detail_rows:
        groups.setdefault(_group_key(row), []).append(row)

    calculated_at = utc_now()
    summary_rows: list[dict[str, Any]] = []
    for (fsn, sku, product_title), rows in sorted(groups.items()):
        customer_rows = [row for row in rows if row.get("return_source") == "customer_return"]
        courier_rows = [row for row in rows if row.get("return_source") == "courier_return"]
        customer_comment_count = sum(1 for row in customer_rows if bool(row.get("comments_present")))
        summary_rows.append(
            {
                "fsn": fsn,
                "sku": sku,
                "product_title": product_title or _first_non_empty(rows, "product_title"),
                "customer_return_count": len(customer_rows),
                "courier_return_count": len(courier_rows),
                "total_return_count": len(rows),
                "customer_comment_count": customer_comment_count,
                "top_customer_return_reason": _top_value(customer_rows, "return_reason"),
                "top_courier_return_reason": _top_value(courier_rows, "return_reason"),
                "top_customer_return_sub_reason": _top_value(customer_rows, "return_sub_reason"),
                "top_courier_return_sub_reason": _top_value(courier_rows, "return_sub_reason"),
                "sample_comment_available": any(bool(row.get("comments_present")) for row in rows),
                "denominator_status": "PENDING_ORDER_DENOMINATOR",
                "customer_return_rate": None,
                "courier_return_rate": None,
                "total_return_rate": None,
                "date_from": date_from or "",
                "date_to": date_to or "",
                "calculated_at": calculated_at,
            }
        )
    return summary_rows


def _write_csv(rows: list[dict[str, Any]], path: Path, fieldnames: list[str]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
    return path


def _write_json(path: Path, payload: dict[str, Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    return path


def build_api_return_intelligence(date_from: str | None, date_to: str | None, max_returns: int = 50, max_joins: int = 50) -> dict[str, Any]:
    customer_payload = fetch_return_items_by_source("customer_return", date_from, date_to, max_returns)
    courier_payload = fetch_return_items_by_source("courier_return", date_from, date_to, max_returns)
    customer_rows = list(customer_payload.get("rows") or [])
    courier_rows = list(courier_payload.get("rows") or [])
    return_rows = customer_rows + courier_rows
    detail_rows = join_returns_to_order_items(return_rows, max_joins=max_joins)
    summary_rows = _build_summary_rows(detail_rows, date_from, date_to)

    config = load_config()
    detail_path = _write_csv(detail_rows, config.output_dir / DETAIL_OUTPUT_FILENAME, DETAIL_COLUMNS)
    summary_path = _write_csv(summary_rows, config.output_dir / SUMMARY_OUTPUT_FILENAME, SUMMARY_COLUMNS)

    warnings: list[str] = []
    if any(str(row.get("join_status") or "") == "JOIN_LIMIT_REACHED" for row in detail_rows):
        warnings.append("Join cap reached before all unique order_item_id values were resolved.")
    if not customer_rows:
        warnings.append("No customer returns were returned for the requested date window.")
    if not courier_rows:
        warnings.append("No courier returns were returned for the requested date window.")
    if any(not _safe_text(row.get("sku")) or not _safe_text(row.get("fsn")) for row in detail_rows if row.get("join_status") in {"JOINED", "CACHE_HIT"}):
        warnings.append("Some joined rows still miss SKU or FSN after lookup.")
    if any(not bool(row.get("comments_present")) for row in customer_rows):
        warnings.append("Some customer return rows do not include comments.")
    status = "SUCCESS_WITH_WARNINGS" if warnings else "SUCCESS"

    summary_json = {
        "status": status,
        "date_from": date_from or "",
        "date_to": date_to or "",
        "customer_return_rows": len(customer_rows),
        "courier_return_rows": len(courier_rows),
        "total_return_rows": len(return_rows),
        "joined_rows": sum(1 for row in detail_rows if str(row.get("join_status") or "").startswith("JOINED") or row.get("join_status") == "CACHE_HIT"),
        "sku_found_count": sum(1 for row in detail_rows if _safe_text(row.get("sku"))),
        "fsn_found_count": sum(1 for row in detail_rows if _safe_text(row.get("fsn"))),
        "comments_found_count": sum(1 for row in detail_rows if bool(row.get("comments_present"))),
        "denominator_status": "PENDING_ORDER_DENOMINATOR",
        "summary_rows": summary_rows,
        "calculated_at": utc_now(),
    }
    summary_json_path = _write_json(config.output_dir / SUMMARY_JSON_FILENAME, summary_json)
    return {
        "status": status,
        "date_from": date_from or "",
        "date_to": date_to or "",
        "customer_return_rows": len(customer_rows),
        "courier_return_rows": len(courier_rows),
        "joined_rows": summary_json["joined_rows"],
        "summary_rows": len(summary_rows),
        "sku_found_count": summary_json["sku_found_count"],
        "fsn_found_count": summary_json["fsn_found_count"],
        "comments_found_count": summary_json["comments_found_count"],
        "denominator_status": "PENDING_ORDER_DENOMINATOR",
        "output_paths": {
            "detail_csv": str(detail_path),
            "summary_csv": str(summary_path),
            "summary_json": str(summary_json_path),
        },
        "warnings": warnings,
    }


def fetch_shipments_by_sku(sku: str, date_from: str | None = None, date_to: str | None = None, states: str | None = None, type: str | None = None) -> dict[str, Any]:
    return fetch_shipments_by_sku_date_range(sku=sku, date_from=date_from, date_to=date_to, max_pages=1)


def collect_return_samples(date_from: str | None, date_to: str | None, max_results: int) -> list[dict[str, Any]]:
    samples: list[dict[str, Any]] = []
    for source in ("customer_return", "courier_return"):
        payload = fetch_return_items_by_source(source, date_from, date_to, max_results)
        for item in list(payload.get("rows") or []):
            samples.append(
                {
                    "return_source": item.get("return_source"),
                    "return_id_present": bool(item.get("return_id")),
                    "order_item_id": item.get("order_item_id") or "",
                    "order_id": item.get("order_id") or "",
                    "return_reason": item.get("return_reason") or "",
                    "return_sub_reason": item.get("return_sub_reason") or "",
                    "comments_present": bool(item.get("comments_present")),
                    "joined_sku": "",
                    "joined_fsn": "",
                    "joined_listing_id": "",
                    "join_status": "PENDING" if item.get("order_item_id") else "MISSING_ORDER_ITEM_ID",
                    "fetched_at": utc_now(),
                }
            )
            if len(samples) >= max(1, max_results):
                break
        if len(samples) >= max(1, max_results):
            break
    _write_csv(samples, load_config().output_dir / SAMPLE_SUMMARY_FILENAME, list(samples[0]) if samples else [
        "return_source",
        "return_id_present",
        "order_item_id",
        "order_id",
        "return_reason",
        "return_sub_reason",
        "comments_present",
        "joined_sku",
        "joined_fsn",
        "joined_listing_id",
        "join_status",
        "fetched_at",
    ])
    return samples


def build_order_item_join_sample(date_from: str | None, date_to: str | None, max_results: int = 5) -> list[dict[str, Any]]:
    samples = collect_return_samples(date_from, date_to, max_results)
    joined_rows = []
    for sample in samples[: max(1, max_results)]:
        order_item_id = _safe_text(sample.get("order_item_id"))
        if not order_item_id:
            joined_rows.append({**sample, "join_status": "MISSING_ORDER_ITEM_ID"})
            continue
        joined = _safe_join_lookup(order_item_id)
        joined_rows.append(
            {
                **sample,
                "joined_sku": joined.get("sku") or "",
                "joined_fsn": joined.get("fsn") or "",
                "joined_listing_id": joined.get("listing_id") or "",
                "join_status": joined.get("join_status") or "JOINED",
                "fetched_at": utc_now(),
            }
        )
    _write_csv(joined_rows, load_config().output_dir / SAMPLE_JOIN_FILENAME, list(joined_rows[0]) if joined_rows else [
        "return_source",
        "return_id_present",
        "order_item_id",
        "order_id",
        "return_reason",
        "return_sub_reason",
        "comments_present",
        "joined_sku",
        "joined_fsn",
        "joined_listing_id",
        "join_status",
        "fetched_at",
    ])
    return joined_rows


def calculate_return_summary_from_samples(date_from: str | None, date_to: str | None, max_results: int = 25) -> dict[str, Any]:
    samples = collect_return_samples(date_from, date_to, max_results)
    customer_rows = [row for row in samples if row.get("return_source") == "customer_return"]
    courier_rows = [row for row in samples if row.get("return_source") == "courier_return"]
    summary = {
        "date_from": date_from or "",
        "date_to": date_to or "",
        "max_results": max_results,
        "sample_rows": len(samples),
        "customer_return_rows": len(customer_rows),
        "courier_return_rows": len(courier_rows),
        "comments_available": any(bool(row.get("comments_present")) for row in samples),
        "order_item_id_available": any(bool(row.get("order_item_id")) for row in samples),
        "sku_needs_join": any(not row.get("joined_sku") for row in samples if row.get("order_item_id")),
        "fsn_needs_join": any(not row.get("joined_fsn") for row in samples if row.get("order_item_id")),
        "join_sample_rows": len(build_order_item_join_sample(date_from, date_to, min(max_results, 5))),
        "calculated_at": utc_now(),
    }
    _write_json(load_config().output_dir / SAMPLE_SUMMARY_JSON_FILENAME, summary)
    return summary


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
    sql = "SELECT return_source, return_reason, customer_comment FROM api_returns"
    if where:
        sql += " WHERE " + " AND ".join(where)
    with connect() as conn:
        rows = [dict(row) for row in conn.execute(sql, params).fetchall()]

    customer = [row for row in rows if row.get("return_source") == "customer_return"]
    courier = [row for row in rows if row.get("return_source") == "courier_return"]
    comment_available = any(_safe_text(row.get("customer_comment")) for row in rows)
    summary = {
        "fsn": fsn or "",
        "sku": sku or "",
        "date_from": date_from or "",
        "date_to": date_to or "",
        "order_item_count": denominator,
        "customer_return_count": len(customer),
        "courier_return_count": len(courier),
        "total_return_count": len(rows),
        "customer_return_rate": round(len(customer) / denominator, 6) if denominator else None,
        "courier_return_rate": round(len(courier) / denominator, 6) if denominator else None,
        "total_return_rate": round(len(rows) / denominator, 6) if denominator else None,
        "top_customer_return_reason": _top_value(customer, "return_reason"),
        "top_courier_return_reason": _top_value(courier, "return_reason"),
        "comment_field_available": 1 if comment_available else 0,
        "calculated_at": utc_now(),
    }
    upsert("api_return_fsn_summary", summary, ["fsn", "sku", "date_from", "date_to"])
    _write_csv([summary], load_config().output_dir / "api_return_fsn_summary.csv", list(summary))
    return {"status": "READY", "summary": summary}


def _customer_risk_level(rate: float | None) -> str:
    if rate is None:
        return ""
    if rate >= 0.20:
        return "Critical Customer Return Risk"
    if rate >= 0.10:
        return "High Customer Return Risk"
    return "Low Customer Return Risk"


def _courier_risk_level(rate: float | None) -> str:
    if rate is None:
        return ""
    if rate >= 0.20:
        return "High Courier/Logistics Risk"
    if rate >= 0.10:
        return "Medium Courier/Logistics Risk"
    return "Low Courier/Logistics Risk"


def _pressure_level(rate: float | None) -> str:
    if rate is None:
        return ""
    if rate >= 0.20:
        return "Critical Operational Pressure"
    if rate >= 0.10:
        return "High Operational Pressure"
    if rate > 0:
        return "Moderate Operational Pressure"
    return "Low Operational Pressure"


def _summary_by_key(rows: list[dict[str, Any]]) -> dict[tuple[str, str], dict[str, Any]]:
    return {(_safe_text(row.get("fsn")), _safe_text(row.get("sku"))): row for row in rows}


def _unique_text_values(rows: list[dict[str, Any]], key: str) -> list[str]:
    seen: set[str] = set()
    values: list[str] = []
    for row in rows:
        value = _safe_text(row.get(key))
        if not value or value in seen:
            continue
        seen.add(value)
        values.append(value)
    return values


def _build_overlap_diagnostic(
    return_rows: list[dict[str, Any]],
    denominator_rows: list[dict[str, Any]],
    populated_rate_rows: int,
    missing_denominator_rows: int,
    overlap_before: int | None = None,
) -> dict[str, Any]:
    return_skus = set(_unique_text_values(return_rows, "sku"))
    denominator_skus = set(_unique_text_values(denominator_rows, "sku"))
    return_fsns = set(_unique_text_values(return_rows, "fsn"))
    denominator_fsns = set(_unique_text_values(denominator_rows, "fsn"))
    return {
        "status": "SUCCESS",
        "return_summary_rows": len(return_rows),
        "denominator_summary_rows": len(denominator_rows),
        "return_sku_count": len(return_skus),
        "denominator_sku_count": len(denominator_skus),
        "return_fsn_count": len(return_fsns),
        "denominator_fsn_count": len(denominator_fsns),
        "overlap_sku_count": len(return_skus & denominator_skus),
        "overlap_fsn_count": len(return_fsns & denominator_fsns),
        "overlap_before": overlap_before if overlap_before is not None else 0,
        "overlap_after": len(return_skus & denominator_skus),
        "missing_denominator_return_rows": missing_denominator_rows,
        "populated_rate_rows": populated_rate_rows,
        "calculated_at": utc_now(),
    }


def calculate_return_rates_with_denominator(date_from: str | None, date_to: str | None) -> dict[str, Any]:
    config = load_config()
    return_summary_path = config.output_dir / SUMMARY_OUTPUT_FILENAME
    denominator_detail_path = config.output_dir / DENOMINATOR_DETAIL_FILENAME
    denominator_summary_path = config.output_dir / DENOMINATOR_SUMMARY_FILENAME
    denominator_json_path = config.output_dir / DENOMINATOR_JSON_FILENAME
    overlap_path = config.output_dir / OVERLAP_DIAGNOSTIC_JSON_FILENAME
    missing_denominator_path = config.output_dir / MISSING_DENOMINATOR_CSV_FILENAME
    previous_overlap = _safe_json_load(overlap_path)
    overlap_before = _safe_int((previous_overlap or {}).get("overlap_sku_count") or (previous_overlap or {}).get("overlap_after"))

    if not return_summary_path.exists():
        empty_overlap = {
            "status": "ERROR",
            "return_summary_rows": 0,
            "denominator_summary_rows": 0,
            "return_sku_count": 0,
            "denominator_sku_count": 0,
            "return_fsn_count": 0,
            "denominator_fsn_count": 0,
            "overlap_sku_count": 0,
            "overlap_fsn_count": 0,
            "overlap_before": overlap_before,
            "overlap_after": 0,
            "missing_denominator_return_rows": 0,
            "populated_rate_rows": 0,
            "calculated_at": utc_now(),
        }
        _write_json(overlap_path, empty_overlap)
        _write_csv([], missing_denominator_path, RETURN_RATE_COLUMNS)
        return {
            "status": "ERROR",
            "date_from": date_from or "",
            "date_to": date_to or "",
            "return_rate_summary_rows": 0,
            "customer_return_rate_populated_count": 0,
            "courier_return_rate_populated_count": 0,
            "return_summary_rows": 0,
            "denominator_summary_rows": 0,
            "return_sku_count": 0,
            "denominator_sku_count": 0,
            "return_fsn_count": 0,
            "denominator_fsn_count": 0,
            "overlap_sku_count": 0,
            "overlap_fsn_count": 0,
            "overlap_before": overlap_before,
            "overlap_after": 0,
            "missing_denominator_return_rows": 0,
            "populated_rate_rows": 0,
            "output_paths": {},
            "warnings": ["Return intelligence summary is missing."],
        }

    with return_summary_path.open("r", encoding="utf-8", newline="") as handle:
        return_rows = list(csv.DictReader(handle))

    denominator_detail_rows: list[dict[str, Any]] = []
    denominator_available = denominator_summary_path.exists()
    denominator_rows: list[dict[str, Any]] = []
    denominator_map: dict[tuple[str, str], dict[str, Any]] = {}
    denominator_mode = "MISSING_DENOMINATOR"
    wider_mode_order_rows = 0
    sku_targeted_order_rows = 0
    if denominator_json_path.exists():
        denominator_json = _safe_json_load(denominator_json_path) or {}
        denominator_mode = _safe_text(denominator_json.get("denominator_mode") or denominator_json.get("mode")) or denominator_mode
        wider_mode_order_rows = _safe_int(denominator_json.get("wider_mode_order_rows"))
        sku_targeted_order_rows = _safe_int(denominator_json.get("sku_targeted_order_rows"))
    if denominator_detail_path.exists():
        with denominator_detail_path.open("r", encoding="utf-8", newline="") as handle:
            denominator_detail_rows = list(csv.DictReader(handle))
        if denominator_detail_rows:
            wider_mode_order_rows = sum(1 for row in denominator_detail_rows if _safe_text(row.get("denominator_source")) in {"wider", "standard"})
            sku_targeted_order_rows = sum(1 for row in denominator_detail_rows if _safe_text(row.get("denominator_source")) == "sku-targeted")
    if denominator_available:
        with denominator_summary_path.open("r", encoding="utf-8", newline="") as handle:
            denominator_rows = list(csv.DictReader(handle))
        denominator_map = _summary_by_key(denominator_rows)

    calculated_at = utc_now()
    output_rows: list[dict[str, Any]] = []
    missing_denominator_rows: list[dict[str, Any]] = []
    customer_rate_populated = 0
    courier_rate_populated = 0

    for row in return_rows:
        key = (_safe_text(row.get("fsn")), _safe_text(row.get("sku")))
        denominator_row = denominator_map.get(key) if denominator_available else None
        order_item_count = _safe_int(denominator_row.get("order_item_count")) if denominator_row else 0
        denominator_status = "READY" if denominator_row and order_item_count else "MISSING_DENOMINATOR"
        customer_return_count = _safe_int(row.get("customer_return_count"))
        courier_return_count = _safe_int(row.get("courier_return_count"))
        total_return_count = _safe_int(row.get("total_return_count"))
        customer_return_rate = round(customer_return_count / order_item_count, 6) if order_item_count else None
        courier_return_rate = round(courier_return_count / order_item_count, 6) if order_item_count else None
        total_return_rate = round(total_return_count / order_item_count, 6) if order_item_count else None
        if denominator_status == "READY":
            customer_rate_populated += 1 if customer_return_rate is not None else 0
            courier_rate_populated += 1 if courier_return_rate is not None else 0
        else:
            missing_denominator_rows.append(
                {
                    "fsn": _safe_text(row.get("fsn")),
                    "sku": _safe_text(row.get("sku")),
                    "product_title": _safe_text(row.get("product_title")),
                    "order_item_count": "",
                    "customer_return_count": customer_return_count,
                    "courier_return_count": courier_return_count,
                    "total_return_count": total_return_count,
                    "customer_return_rate": "",
                    "courier_return_rate": "",
                    "total_return_rate": "",
                    "customer_return_risk_level": "",
                    "courier_return_risk_level": "",
                    "total_return_pressure_level": "",
                    "top_customer_return_reason": _safe_text(row.get("top_customer_return_reason")),
                    "top_courier_return_reason": _safe_text(row.get("top_courier_return_reason")),
                    "sample_comment_available": row.get("sample_comment_available"),
                    "denominator_status": denominator_status,
                    "calculated_at": calculated_at,
                }
            )

        output_rows.append(
            {
                "fsn": _safe_text(row.get("fsn")),
                "sku": _safe_text(row.get("sku")),
                "product_title": _safe_text(row.get("product_title")) or _safe_text(denominator_row.get("product_title") if denominator_row else ""),
                "order_item_count": order_item_count if denominator_status == "READY" else "",
                "customer_return_count": customer_return_count,
                "courier_return_count": courier_return_count,
                "total_return_count": total_return_count,
                "customer_return_rate": customer_return_rate,
                "courier_return_rate": courier_return_rate,
                "total_return_rate": total_return_rate,
                "customer_return_risk_level": _customer_risk_level(customer_return_rate),
                "courier_return_risk_level": _courier_risk_level(courier_return_rate),
                "total_return_pressure_level": _pressure_level(total_return_rate),
                "top_customer_return_reason": _safe_text(row.get("top_customer_return_reason")),
                "top_courier_return_reason": _safe_text(row.get("top_courier_return_reason")),
                "sample_comment_available": row.get("sample_comment_available"),
                "denominator_status": denominator_status,
                "calculated_at": calculated_at,
            }
        )

    output_csv_path = config.output_dir / RETURN_RATE_OUTPUT_FILENAME
    output_json_path = config.output_dir / RETURN_RATE_JSON_FILENAME
    _write_csv(output_rows, output_csv_path, RETURN_RATE_COLUMNS)
    _write_csv(missing_denominator_rows, missing_denominator_path, RETURN_RATE_COLUMNS)
    overlap_json = _build_overlap_diagnostic(return_rows, denominator_rows, len(output_rows) - len(missing_denominator_rows), len(missing_denominator_rows))
    overlap_json["status"] = "SUCCESS_WITH_WARNINGS" if missing_denominator_rows else "SUCCESS"
    overlap_json["overlap_before"] = overlap_before
    overlap_json["overlap_after"] = overlap_json.get("overlap_sku_count", 0)
    _write_json(overlap_path, overlap_json)
    output_json = {
        "status": "SUCCESS" if denominator_available and not missing_denominator_rows else "SUCCESS_WITH_WARNINGS",
        "denominator_status": "READY" if denominator_available and not missing_denominator_rows else "MISSING_DENOMINATOR",
        "denominator_mode": denominator_mode,
        "date_from": date_from or "",
        "date_to": date_to or "",
        "return_rate_summary_rows": len(output_rows),
        "customer_return_rate_populated_count": customer_rate_populated,
        "courier_return_rate_populated_count": courier_rate_populated,
        "return_summary_rows": len(return_rows),
        "denominator_summary_rows": len(denominator_rows),
        "return_sku_count": overlap_json["return_sku_count"],
        "denominator_sku_count": overlap_json["denominator_sku_count"],
        "return_fsn_count": overlap_json["return_fsn_count"],
        "denominator_fsn_count": overlap_json["denominator_fsn_count"],
        "overlap_sku_count": overlap_json["overlap_sku_count"],
        "overlap_fsn_count": overlap_json["overlap_fsn_count"],
        "overlap_before": overlap_before,
        "overlap_after": overlap_json.get("overlap_after", 0),
        "missing_denominator_return_rows": len(missing_denominator_rows),
        "populated_rate_rows": len(output_rows) - len(missing_denominator_rows),
        "wider_mode_order_rows": wider_mode_order_rows,
        "sku_targeted_order_rows": sku_targeted_order_rows,
        "denominator_detail_rows": len(denominator_detail_rows),
        "output_paths": {
            "return_rate_summary_csv": str(output_csv_path),
            "return_rate_summary_json": str(output_json_path),
            "overlap_diagnostic_json": str(overlap_path),
            "missing_denominator_csv": str(missing_denominator_path),
            "denominator_detail_csv": str(denominator_detail_path),
            "denominator_summary_csv": str(denominator_summary_path),
            "denominator_json": str(denominator_json_path),
        },
        "warnings": [] if denominator_available and not missing_denominator_rows else (
            ["Order denominator summary is missing."]
            if not denominator_available
            else ["Return counts/comments are available, but return % requires matching order denominator rows."]
        ),
        "calculated_at": calculated_at,
    }
    _write_json(output_json_path, output_json)
    return output_json


def _cache_returns(source: str, payload: Any) -> None:
    for item in _extract_items(payload):
        if not isinstance(item, dict):
            continue
        row = _safe_return_row(source, item)
        if row:
            _cache_return_row(row)


def _trim_return_payload(payload: Any, max_results: int) -> list[dict[str, Any]]:
    return _extract_items(payload)[: max(1, max_results)]


def _safe_return_sample_row(source: str, item: dict[str, Any]) -> dict[str, Any]:
    order_item_id = _safe_text(_pick(item, "orderItemId", "order_item_id"))
    return {
        "return_source": source,
        "return_id_present": bool(_pick(item, "returnId", "return_id", "id")),
        "order_item_id": order_item_id or "",
        "order_id": _safe_text(_pick(item, "orderId", "order_id")),
        "return_reason": _safe_text(_pick(item, "returnReason", "reason")),
        "return_sub_reason": _safe_text(_pick(item, "returnSubReason", "subReason")),
        "comments_present": bool(_detect_comment_fields(item)),
        "joined_sku": "",
        "joined_fsn": "",
        "joined_listing_id": "",
        "join_status": "PENDING" if order_item_id else "MISSING_ORDER_ITEM_ID",
        "fetched_at": utc_now(),
    }


def _enrich_return_sample(sample: dict[str, Any]) -> dict[str, Any]:
    order_item_id = _safe_text(sample.get("order_item_id"))
    if not order_item_id:
        return {**sample, "join_status": "MISSING_ORDER_ITEM_ID"}
    joined = _safe_join_lookup(order_item_id)
    return {
        **sample,
        "joined_sku": joined.get("sku") or "",
        "joined_fsn": joined.get("fsn") or "",
        "joined_listing_id": joined.get("listing_id") or "",
        "join_status": joined.get("join_status") or "JOINED",
        "fetched_at": utc_now(),
    }


def _write_sample_csv(rows: list[dict[str, Any]], filename: str) -> Path:
    config = load_config()
    config.output_dir.mkdir(parents=True, exist_ok=True)
    path = config.output_dir / filename
    if not rows:
        if filename.endswith(".csv"):
            path.write_text(",".join([]), encoding="utf-8")
        else:
            path.write_text("", encoding="utf-8")
        return path
    fieldnames = list(rows[0])
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    return path


def _write_sample_summary_json(summary: dict[str, Any]) -> Path:
    config = load_config()
    config.output_dir.mkdir(parents=True, exist_ok=True)
    path = config.output_dir / SAMPLE_SUMMARY_JSON_FILENAME
    path.write_text(json.dumps(summary, indent=2, sort_keys=True), encoding="utf-8")
    return path


def _write_summary_csv() -> Path:
    config = load_config()
    config.output_dir.mkdir(parents=True, exist_ok=True)
    path = config.output_dir / "api_return_fsn_summary.csv"
    with connect() as conn:
        rows = [dict(row) for row in conn.execute("SELECT * FROM api_return_fsn_summary").fetchall()]
    if rows:
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]), extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)
    return path
