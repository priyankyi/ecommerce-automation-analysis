"""Flipkart API Monthly Sync v1 for the isolated API P&L app."""

from __future__ import annotations

import csv
import json
from collections import Counter
from pathlib import Path
from typing import Any

import pandas as pd

from .client import FlipkartApiClient
from .config import load_config
from .orders import lookup_order_item
from .db import utc_now


MONTHLY_ORDERS_DETAIL_FILENAME = "api_monthly_orders_detail.csv"
MONTHLY_RETURNS_DETAIL_FILENAME = "api_monthly_returns_detail.csv"
MONTHLY_SUMMARY_FILENAME = "api_monthly_fsn_sku_summary.csv"
MONTHLY_SUMMARY_JSON_FILENAME = "api_monthly_fsn_sku_summary.json"
MONTHLY_RUN_SUMMARY_JSON_FILENAME = "api_monthly_sync_run_summary.json"

ORDER_DETAIL_COLUMNS = [
    "order_item_id",
    "order_id",
    "shipment_id",
    "sku",
    "fsn",
    "listing_id",
    "product_title",
    "order_date",
    "order_status",
    "shipment_status",
    "quantity",
    "selling_price",
    "total_price",
    "courier_return",
    "fetched_at",
]

RETURN_DETAIL_COLUMNS = [
    "return_source",
    "return_id",
    "order_item_id",
    "order_id",
    "return_reason",
    "return_sub_reason",
    "comments",
    "comments_present",
    "return_status",
    "created_at",
    "modified_at",
    "completed_at",
    "tracking_id",
    "sku",
    "fsn",
    "listing_id",
    "product_title",
    "order_status",
    "shipment_status",
    "courier_return",
    "join_status",
    "fetched_at",
]

SUMMARY_COLUMNS = [
    "fsn",
    "sku",
    "product_title",
    "listing_id",
    "ordered_qty",
    "order_item_count",
    "delivered_or_fulfilled_qty",
    "cancelled_qty",
    "customer_return_qty",
    "courier_return_qty",
    "total_return_qty",
    "customer_return_rate",
    "courier_return_rate",
    "total_return_rate",
    "customer_return_count",
    "courier_return_count",
    "top_customer_return_reason",
    "top_customer_return_sub_reason",
    "top_courier_return_reason",
    "top_courier_return_sub_reason",
    "comments_count",
    "sample_comment_available",
    "denominator_status",
    "customer_return_risk_level",
    "courier_return_risk_level",
    "total_return_pressure_level",
    "cogs_status",
    "google_demand_status",
    "pnl_status",
    "suggested_action",
    "action_reason",
    "date_from",
    "date_to",
    "calculated_at",
]


def _safe_text(value: Any) -> str:
    if value in (None, ""):
        return ""
    text = str(value).strip()
    return "" if text.lower() == "nan" else text


def _safe_int(value: Any) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return 0


def _safe_float(value: Any) -> float | None:
    if value in (None, ""):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _pick(payload: dict[str, Any], *names: str) -> Any:
    for name in names:
        if name in payload:
            return payload.get(name)
    return None


def _extract_dict_records(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if not isinstance(payload, dict):
        return []

    candidate_keys = [
        "orders",
        "orderItems",
        "shipments",
        "returnItems",
        "returns",
        "items",
        "content",
        "data",
        "result",
    ]
    for key in candidate_keys:
        value = payload.get(key)
        if isinstance(value, list):
            records = [item for item in value if isinstance(item, dict)]
            if records:
                return records
        if isinstance(value, dict):
            nested = _extract_dict_records(value)
            if nested:
                return nested

    for value in payload.values():
        if isinstance(value, dict):
            nested = _extract_dict_records(value)
            if nested:
                return nested
    return [payload]


def _flatten_order_item_records(payload: Any) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for item in _extract_dict_records(payload):
        nested_items = item.get("orderItems")
        if isinstance(nested_items, list) and nested_items:
            for nested_item in nested_items:
                if isinstance(nested_item, dict):
                    rows.append({**item, **nested_item})
        else:
            rows.append(dict(item))
    return rows


def _flatten_return_records(payload: Any) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for item in _extract_dict_records(payload):
        nested_items = item.get("returnItems")
        if isinstance(nested_items, list) and nested_items:
            for nested_item in nested_items:
                if isinstance(nested_item, dict):
                    rows.append({**item, **nested_item})
        else:
            rows.append(dict(item))
    return rows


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


def _safe_page_size(page_size: int, ceiling: int) -> int:
    return max(1, min(ceiling, page_size))


def _order_request_body(date_from: str | None, date_to: str | None, page_size: int) -> dict[str, Any]:
    return {
        "filter": {
            "orderDate": {"fromDate": date_from, "toDate": date_to},
        },
        "pagination": {"pageSize": page_size},
        "sort": {"field": "orderDate", "order": "desc"},
    }


def _return_request_params(source: str, date_from: str | None, date_to: str | None, page_size: int) -> dict[str, Any]:
    return {
        "source": source,
        "fromDate": date_from,
        "toDate": date_to,
        "pageSize": page_size,
    }


def _normalize_order_row(row: dict[str, Any]) -> dict[str, Any] | None:
    order_item_id = _safe_text(_pick(row, "orderItemId", "order_item_id"))
    if not order_item_id:
        return None
    quantity = _safe_float(_pick(row, "quantity", "qty", "itemQuantity"))
    return {
        "order_item_id": order_item_id,
        "order_id": _safe_text(_pick(row, "orderId", "order_id")),
        "shipment_id": _safe_text(_pick(row, "shipmentId", "shipment_id")),
        "sku": _safe_text(_pick(row, "sku")),
        "fsn": _safe_text(_pick(row, "fsn")),
        "listing_id": _safe_text(_pick(row, "listingId", "listing_id")),
        "product_title": _safe_text(_pick(row, "productTitle", "title", "product_name")),
        "order_date": _safe_text(_pick(row, "orderDate", "order_date", "createdAt", "created_at")),
        "order_status": _safe_text(_pick(row, "orderStatus", "order_status", "status")),
        "shipment_status": _safe_text(_pick(row, "shipmentStatus", "shipment_status")),
        "quantity": quantity,
        "selling_price": _safe_float(_pick(row, "sellingPrice", "selling_price", "salePrice", "itemPrice")),
        "total_price": _safe_float(_pick(row, "totalPrice", "total_price", "itemTotalPrice", "grossAmount")),
        "courier_return": _safe_text(_pick(row, "courierReturn", "courier_return")),
        "fetched_at": utc_now(),
    }


def _normalize_return_row(source: str, row: dict[str, Any]) -> dict[str, Any] | None:
    return_id = _safe_text(_pick(row, "returnId", "return_id", "id"))
    order_item_id = _safe_text(_pick(row, "orderItemId", "order_item_id"))
    if not return_id and not order_item_id:
        return None
    comments = _safe_text(_pick(row, "comments", "buyerComments", "customerComments", "customer_comment", "remarks", "notes", "description"))
    return {
        "return_source": source,
        "return_id": return_id,
        "order_item_id": order_item_id,
        "order_id": _safe_text(_pick(row, "orderId", "order_id")),
        "return_reason": _safe_text(_pick(row, "returnReason", "reason")),
        "return_sub_reason": _safe_text(_pick(row, "returnSubReason", "subReason")),
        "comments": comments,
        "comments_present": bool(comments),
        "return_status": _safe_text(_pick(row, "returnStatus", "status")),
        "created_at": _safe_text(_pick(row, "createdAt", "created_at")),
        "modified_at": _safe_text(_pick(row, "modifiedAt", "modified_at")),
        "completed_at": _safe_text(_pick(row, "completedAt", "completed_at", "closedAt")),
        "tracking_id": _safe_text(_pick(row, "trackingId", "tracking_id")),
        "fetched_at": utc_now(),
    }


def _dedupe_rows(rows: list[dict[str, Any]], primary_key: str) -> list[dict[str, Any]]:
    seen_primary: set[str] = set()
    seen_fallback: set[tuple[str, str, str, str]] = set()
    deduped: list[dict[str, Any]] = []
    for row in rows:
        primary_value = _safe_text(row.get(primary_key))
        if primary_value:
            if primary_value in seen_primary:
                continue
            seen_primary.add(primary_value)
            deduped.append(row)
            continue
        fallback = (
            _safe_text(row.get("order_id")),
            _safe_text(row.get("shipment_id")),
            _safe_text(row.get("sku")),
            _safe_text(row.get("fsn")),
        )
        if fallback in seen_fallback:
            continue
        seen_fallback.add(fallback)
        deduped.append(row)
    return deduped


def _read_only_paginated_fetch(
    client: FlipkartApiClient,
    *,
    method: str,
    path: str,
    initial_params: dict[str, Any] | None = None,
    initial_json_body: dict[str, Any] | None = None,
    max_pages: int,
) -> tuple[list[dict[str, Any]], list[str]]:
    rows: list[dict[str, Any]] = []
    warnings: list[str] = []
    next_url: str | None = None
    request_json = dict(initial_json_body or {})
    request_params = dict(initial_params or {})

    for page_number in range(1, max(1, max_pages) + 1):
        if page_number == 1:
            result = client.request(method, path, params=request_params or None, json_body=request_json or None)
        else:
            if not next_url:
                break
            result = client.get(next_url)

        payload = result.get("data")
        if method.upper() == "POST":
            records = _flatten_order_item_records(payload)
        else:
            records = _flatten_return_records(payload)

        if result.get("status") != "READY" and not records:
            warnings.append(f"{path} was unavailable for read-only monthly sync.")
            break
        if not records:
            break
        rows.extend(records)

        payload_dict = payload if isinstance(payload, dict) else {}
        next_url = _safe_text(payload_dict.get("nextPageUrl") or payload_dict.get("nextPageURL"))
        if not next_url:
            break

    return rows, warnings


def _extract_order_search_rows(date_from: str | None, date_to: str | None, max_pages: int, page_size: int) -> tuple[list[dict[str, Any]], list[str]]:
    client = FlipkartApiClient()
    safe_page_size = _safe_page_size(page_size, 20)
    raw_rows, warnings = _read_only_paginated_fetch(
        client,
        method="POST",
        path="/sellers/v2/orders/search",
        initial_json_body=_order_request_body(date_from, date_to, safe_page_size),
        max_pages=max_pages,
    )
    normalized_rows = []
    for row in raw_rows:
        normalized = _normalize_order_row(row)
        if normalized:
            normalized_rows.append(normalized)
    return _dedupe_rows(normalized_rows, "order_item_id"), warnings


def _extract_return_rows(source: str, date_from: str | None, date_to: str | None, max_pages: int, page_size: int) -> tuple[list[dict[str, Any]], list[str]]:
    client = FlipkartApiClient()
    safe_page_size = _safe_page_size(page_size, 25)
    raw_rows, warnings = _read_only_paginated_fetch(
        client,
        method="GET",
        path="/sellers/v2/returns",
        initial_params=_return_request_params(source, date_from, date_to, safe_page_size),
        max_pages=max_pages,
    )
    normalized_rows = []
    for row in raw_rows:
        normalized = _normalize_return_row(source, row)
        if normalized:
            normalized_rows.append(normalized)
    return _dedupe_rows(normalized_rows, "return_id"), warnings


def sync_orders_for_date_range(date_from: str | None, date_to: str | None, max_pages: int = 25, page_size: int = 20) -> pd.DataFrame:
    rows, _warnings = _extract_order_search_rows(date_from, date_to, max_pages=max_pages, page_size=page_size)
    frame = pd.DataFrame(rows, columns=ORDER_DETAIL_COLUMNS)
    if frame.empty:
        return pd.DataFrame(columns=ORDER_DETAIL_COLUMNS)
    return frame[ORDER_DETAIL_COLUMNS].copy()


def sync_returns_for_date_range(date_from: str | None, date_to: str | None, max_pages: int = 25, page_size: int = 25) -> pd.DataFrame:
    customer_rows, _customer_warnings = _extract_return_rows("customer_return", date_from, date_to, max_pages=max_pages, page_size=page_size)
    courier_rows, _courier_warnings = _extract_return_rows("courier_return", date_from, date_to, max_pages=max_pages, page_size=page_size)
    rows = customer_rows + courier_rows
    frame = pd.DataFrame(rows, columns=RETURN_DETAIL_COLUMNS[: len(RETURN_DETAIL_COLUMNS)])
    if frame.empty:
        return pd.DataFrame(columns=RETURN_DETAIL_COLUMNS)

    for column in RETURN_DETAIL_COLUMNS:
        if column not in frame.columns:
            frame[column] = ""

    return frame[RETURN_DETAIL_COLUMNS].copy()


def _order_lookup_map(orders_df: pd.DataFrame) -> dict[str, dict[str, Any]]:
    if orders_df.empty or "order_item_id" not in orders_df.columns:
        return {}
    lookup: dict[str, dict[str, Any]] = {}
    for _, row in orders_df.iterrows():
        order_item_id = _safe_text(row.get("order_item_id"))
        if not order_item_id:
            continue
        lookup[order_item_id] = {column: row.get(column) for column in ORDER_DETAIL_COLUMNS}
    return lookup


def join_returns_to_orders(orders_df: pd.DataFrame, returns_df: pd.DataFrame, max_join_lookups: int = 10) -> pd.DataFrame:
    if returns_df.empty:
        return pd.DataFrame(columns=RETURN_DETAIL_COLUMNS)

    order_lookup = _order_lookup_map(orders_df)
    joined_rows: list[dict[str, Any]] = []
    live_lookup_cache: dict[str, dict[str, Any]] = {}
    live_lookup_cap = max(0, int(max_join_lookups or 0))

    for _, row in returns_df.iterrows():
        merged = row.to_dict()
        order_item_id = _safe_text(merged.get("order_item_id"))
        join_status = "MISSING_ORDER_ITEM_ID"
        order_row = order_lookup.get(order_item_id) if order_item_id else None

        if order_row:
            for column in ("order_id", "sku", "fsn", "listing_id", "product_title", "order_status", "shipment_status", "courier_return"):
                if not _safe_text(merged.get(column)):
                    merged[column] = order_row.get(column, "")
            join_status = "ORDER_JOINED"
        elif order_item_id:
            if order_item_id in live_lookup_cache:
                live_row = live_lookup_cache[order_item_id]
                join_status = live_row.get("join_status", "LIVE_LOOKUP_HIT")
            elif len(live_lookup_cache) < live_lookup_cap:
                live_result = lookup_order_item(order_item_id)
                fields = live_result.get("fields") or {}
                live_row = {
                    "order_id": _safe_text(fields.get("order_id")),
                    "sku": _safe_text(fields.get("sku")),
                    "fsn": _safe_text(fields.get("fsn")),
                    "listing_id": _safe_text(fields.get("listing_id")),
                    "product_title": _safe_text(fields.get("product_title")),
                    "order_status": _safe_text(fields.get("order_status")),
                    "shipment_status": _safe_text(fields.get("shipment_status")),
                    "courier_return": _safe_text(fields.get("courier_return")),
                    "join_status": "LIVE_LOOKUP_HIT" if _safe_text(fields.get("sku")) or _safe_text(fields.get("fsn")) else "LIVE_LOOKUP_EMPTY",
                }
                live_lookup_cache[order_item_id] = live_row
                join_status = live_row["join_status"]
            else:
                live_row = {}
                join_status = "LIVE_LOOKUP_LIMIT_REACHED"

            for column in ("order_id", "sku", "fsn", "listing_id", "product_title", "order_status", "shipment_status", "courier_return"):
                if not _safe_text(merged.get(column)) and _safe_text(live_row.get(column)):
                    merged[column] = live_row.get(column, "")
        else:
            join_status = "MISSING_ORDER_ITEM_ID"

        merged["join_status"] = join_status
        for column in RETURN_DETAIL_COLUMNS:
            if column not in merged:
                merged[column] = ""
        joined_rows.append({column: merged.get(column, "") for column in RETURN_DETAIL_COLUMNS})

    return pd.DataFrame(joined_rows, columns=RETURN_DETAIL_COLUMNS)


def _status_text(row: dict[str, Any]) -> str:
    return " ".join(_safe_text(row.get(column)).lower() for column in ("order_status", "shipment_status") if _safe_text(row.get(column)))


def _is_delivered_or_fulfilled(row: dict[str, Any]) -> bool:
    status = _status_text(row)
    return any(token in status for token in ("delivered", "fulfilled", "shipped", "dispatch", "completed", "complete", "in transit", "packed"))


def _is_cancelled(row: dict[str, Any]) -> bool:
    return "cancel" in _status_text(row)


def _row_quantity(row: dict[str, Any]) -> float:
    quantity = _safe_float(row.get("quantity"))
    return quantity if quantity is not None else 1.0


def _group_key(row: dict[str, Any]) -> tuple[str, str, str, str]:
    return (
        _safe_text(row.get("fsn")),
        _safe_text(row.get("sku")),
        _safe_text(row.get("product_title")),
        _safe_text(row.get("listing_id")),
    )


def _top_value(rows: list[dict[str, Any]], key: str) -> str:
    counts = Counter(_safe_text(row.get(key)) for row in rows if _safe_text(row.get(key)))
    return counts.most_common(1)[0][0] if counts else ""


def _risk_level_customer(rate: float | None) -> str:
    if rate is None:
        return ""
    if rate >= 0.20:
        return "Critical Customer Return Risk"
    if rate >= 0.10:
        return "High Customer Return Risk"
    return "Low Customer Return Risk"


def _risk_level_courier(rate: float | None) -> str:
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


def _action_text(
    customer_rate: float | None,
    courier_rate: float | None,
    cogs_status: str,
    google_demand_status: str,
) -> tuple[str, str]:
    customer_rate_value = customer_rate if customer_rate is not None else -1.0
    courier_rate_value = courier_rate if courier_rate is not None else -1.0
    cogs_pending = cogs_status.upper() == "COGS_PENDING"
    demand_pending = google_demand_status.upper() == "GOOGLE_DEMAND_PENDING"

    if customer_rate_value >= 0.20:
        return "Fix Product/Listing/QC First", "Customer return risk is critical, so product quality and listing validation take priority."
    if customer_rate_value >= 0.10:
        return "Review Product/Listing Before Ads", "Customer return risk is elevated, so review product/listing quality before spending on ads."
    if courier_rate_value >= 0.20 and customer_rate_value < 0.10:
        return "Check Logistics/RTO; Test Ads Carefully", "Courier return risk is high while customer risk is low, so focus on logistics before scaling demand."
    if cogs_pending:
        return "Fill COGS First", "COGS is still pending, so economics need to be filled before any scaling decision."
    if demand_pending:
        return "Demand Pending; Prepare for Ads", "Customer return risk is low and Google demand is still pending, so prepare inputs before spend decisions."
    return "Prepare for Ads", "Return risk is low, but scale decisions remain gated until COGS and Google demand are available."


def build_monthly_fsn_sku_summary(orders_df: pd.DataFrame, returns_df: pd.DataFrame, date_from: str | None, date_to: str | None) -> pd.DataFrame:
    if returns_df.empty and orders_df.empty:
        return pd.DataFrame(columns=SUMMARY_COLUMNS)

    joined_returns_df = join_returns_to_orders(orders_df, returns_df, max_join_lookups=0)
    joined_return_rows = joined_returns_df.to_dict("records") if not joined_returns_df.empty else []
    order_rows = orders_df.to_dict("records") if not orders_df.empty else []

    grouped_orders: dict[tuple[str, str, str, str], list[dict[str, Any]]] = {}
    grouped_returns: dict[tuple[str, str, str, str], list[dict[str, Any]]] = {}

    for row in order_rows:
        grouped_orders.setdefault(_group_key(row), []).append(row)
    for row in joined_return_rows:
        grouped_returns.setdefault(_group_key(row), []).append(row)

    all_keys = sorted(set(grouped_orders) | set(grouped_returns))
    calculated_at = utc_now()
    summary_rows: list[dict[str, Any]] = []

    for key in all_keys:
        order_group = grouped_orders.get(key, [])
        return_group = grouped_returns.get(key, [])
        customer_rows = [row for row in return_group if _safe_text(row.get("return_source")) == "customer_return"]
        courier_rows = [row for row in return_group if _safe_text(row.get("return_source")) == "courier_return"]

        ordered_qty = round(sum(_row_quantity(row) for row in order_group), 3)
        order_item_count = len({ _safe_text(row.get("order_item_id")) for row in order_group if _safe_text(row.get("order_item_id")) })
        delivered_or_fulfilled_qty = round(sum(_row_quantity(row) for row in order_group if _is_delivered_or_fulfilled(row)), 3)
        cancelled_qty = round(sum(_row_quantity(row) for row in order_group if _is_cancelled(row)), 3)
        unknown_qty = max(ordered_qty - delivered_or_fulfilled_qty - cancelled_qty, 0.0)

        if ordered_qty <= 0:
            denominator_qty = 0.0
            denominator_status = "MISSING_DENOMINATOR"
        elif delivered_or_fulfilled_qty > 0 and unknown_qty == 0:
            denominator_qty = delivered_or_fulfilled_qty
            denominator_status = "READY"
        elif delivered_or_fulfilled_qty > 0:
            denominator_qty = delivered_or_fulfilled_qty
            denominator_status = "PARTIAL_DENOMINATOR"
        else:
            denominator_qty = max(ordered_qty - cancelled_qty, 0.0)
            if denominator_qty > 0:
                denominator_status = "PARTIAL_DENOMINATOR"
            else:
                denominator_status = "MISSING_DENOMINATOR"

        customer_return_count = len(customer_rows)
        courier_return_count = len(courier_rows)
        total_return_qty = customer_return_count + courier_return_count
        customer_return_qty = customer_return_count
        courier_return_qty = courier_return_count

        customer_return_rate = round(customer_return_qty / denominator_qty, 6) if denominator_qty and denominator_status != "MISSING_DENOMINATOR" else None
        courier_return_rate = round(courier_return_qty / denominator_qty, 6) if denominator_qty and denominator_status != "MISSING_DENOMINATOR" else None
        total_return_rate = round(total_return_qty / denominator_qty, 6) if denominator_qty and denominator_status != "MISSING_DENOMINATOR" else None

        customer_risk = _risk_level_customer(customer_return_rate)
        courier_risk = _risk_level_courier(courier_return_rate)
        pressure = _pressure_level(total_return_rate)
        cogs_status = "COGS_PENDING"
        google_demand_status = "GOOGLE_DEMAND_PENDING"
        pnl_status = "PNL_UNAVAILABLE_REPORTS_API_BLOCKED"
        suggested_action, action_reason = _action_text(customer_return_rate, courier_return_rate, cogs_status, google_demand_status)
        summary_rows.append(
            {
                "fsn": key[0],
                "sku": key[1],
                "product_title": key[2] or _top_value(order_group, "product_title") or _top_value(return_group, "product_title"),
                "listing_id": key[3] or _top_value(order_group, "listing_id") or _top_value(return_group, "listing_id"),
                "ordered_qty": ordered_qty,
                "order_item_count": order_item_count,
                "delivered_or_fulfilled_qty": delivered_or_fulfilled_qty,
                "cancelled_qty": cancelled_qty,
                "customer_return_qty": customer_return_qty,
                "courier_return_qty": courier_return_qty,
                "total_return_qty": total_return_qty,
                "customer_return_rate": customer_return_rate,
                "courier_return_rate": courier_return_rate,
                "total_return_rate": total_return_rate,
                "customer_return_count": customer_return_count,
                "courier_return_count": courier_return_count,
                "top_customer_return_reason": _top_value(customer_rows, "return_reason"),
                "top_customer_return_sub_reason": _top_value(customer_rows, "return_sub_reason"),
                "top_courier_return_reason": _top_value(courier_rows, "return_reason"),
                "top_courier_return_sub_reason": _top_value(courier_rows, "return_sub_reason"),
                "comments_count": sum(1 for row in return_group if bool(row.get("comments_present"))),
                "sample_comment_available": any(bool(row.get("comments_present")) for row in return_group),
                "denominator_status": denominator_status,
                "customer_return_risk_level": customer_risk,
                "courier_return_risk_level": courier_risk,
                "total_return_pressure_level": pressure,
                "cogs_status": cogs_status,
                "google_demand_status": google_demand_status,
                "pnl_status": pnl_status,
                "suggested_action": suggested_action,
                "action_reason": action_reason,
                "date_from": date_from or "",
                "date_to": date_to or "",
                "calculated_at": calculated_at,
            }
        )

    frame = pd.DataFrame(summary_rows)
    if frame.empty:
        return pd.DataFrame(columns=SUMMARY_COLUMNS)
    for column in SUMMARY_COLUMNS:
        if column not in frame.columns:
            frame[column] = ""
    return frame[SUMMARY_COLUMNS].copy()


def _read_csv_frame(path: Path, columns: list[str]) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame(columns=columns)
    try:
        frame = pd.read_csv(path)
    except Exception:
        return pd.DataFrame(columns=columns)
    for column in columns:
        if column not in frame.columns:
            frame[column] = ""
    return frame[columns].copy()


def _summary_json_from_frame(
    summary_frame: pd.DataFrame,
    date_from: str | None,
    date_to: str | None,
    orders_rows: int,
    returns_rows: int,
    customer_return_rows: int,
    courier_return_rows: int,
    joined_rows: int,
    warnings: list[str],
    output_paths: dict[str, str],
) -> dict[str, Any]:
    if summary_frame.empty:
        summary_rows = []
    else:
        summary_rows = summary_frame.to_dict("records")

    customer_rate_populated = sum(1 for row in summary_rows if _safe_float(row.get("customer_return_rate")) is not None)
    courier_rate_populated = sum(1 for row in summary_rows if _safe_float(row.get("courier_return_rate")) is not None)
    missing_denominator_rows = sum(1 for row in summary_rows if _safe_text(row.get("denominator_status")).upper() == "MISSING_DENOMINATOR")
    cogs_pending_count = sum(1 for row in summary_rows if _safe_text(row.get("cogs_status")).upper() == "COGS_PENDING")
    google_demand_pending_count = sum(1 for row in summary_rows if _safe_text(row.get("google_demand_status")).upper() == "GOOGLE_DEMAND_PENDING")
    pnl_unavailable_count = sum(1 for row in summary_rows if _safe_text(row.get("pnl_status")).upper() == "PNL_UNAVAILABLE_REPORTS_API_BLOCKED")
    payload = {
        "status": "SUCCESS_WITH_WARNINGS" if warnings else "SUCCESS",
        "date_from": date_from or "",
        "date_to": date_to or "",
        "order_rows": orders_rows,
        "return_rows": returns_rows,
        "customer_return_rows": customer_return_rows,
        "courier_return_rows": courier_return_rows,
        "joined_return_rows": joined_rows,
        "summary_rows": len(summary_rows),
        "customer_return_rate_populated_count": customer_rate_populated,
        "courier_return_rate_populated_count": courier_rate_populated,
        "missing_denominator_rows": missing_denominator_rows,
        "cogs_pending_count": cogs_pending_count,
        "google_demand_pending_count": google_demand_pending_count,
        "pnl_unavailable_count": pnl_unavailable_count,
        "warnings": warnings,
        "output_paths": output_paths,
        "calculated_at": utc_now(),
    }
    return payload


def run_monthly_sync_pipeline(
    date_from: str | None,
    date_to: str | None,
    max_order_pages: int = 25,
    max_return_pages: int = 25,
    page_size: int = 20,
    max_join_lookups: int = 10,
) -> dict[str, Any]:
    config = load_config()
    orders_df = sync_orders_for_date_range(date_from, date_to, max_pages=max_order_pages, page_size=page_size)
    returns_df = sync_returns_for_date_range(date_from, date_to, max_pages=max_return_pages, page_size=page_size)
    joined_returns_df = join_returns_to_orders(orders_df, returns_df, max_join_lookups=max_join_lookups)
    summary_df = build_monthly_fsn_sku_summary(orders_df, joined_returns_df, date_from, date_to)

    orders_path = config.output_dir / MONTHLY_ORDERS_DETAIL_FILENAME
    returns_path = config.output_dir / MONTHLY_RETURNS_DETAIL_FILENAME
    summary_path = config.output_dir / MONTHLY_SUMMARY_FILENAME
    summary_json_path = config.output_dir / MONTHLY_SUMMARY_JSON_FILENAME
    run_summary_path = config.output_dir / MONTHLY_RUN_SUMMARY_JSON_FILENAME

    _write_csv(orders_df.to_dict("records"), orders_path, ORDER_DETAIL_COLUMNS)
    _write_csv(returns_df.to_dict("records"), returns_path, RETURN_DETAIL_COLUMNS)
    _write_csv(summary_df.to_dict("records"), summary_path, SUMMARY_COLUMNS)

    joined_return_rows = int(len(joined_returns_df.index))
    warnings: list[str] = []
    if orders_df.empty:
        warnings.append("No order rows were returned for the selected date range.")
    if returns_df.empty:
        warnings.append("No return rows were returned for the selected date range.")
    if joined_returns_df.empty:
        warnings.append("No joined return rows were produced.")
    if any(_safe_text(row.get("join_status")).upper() == "LIVE_LOOKUP_LIMIT_REACHED" for row in joined_returns_df.to_dict("records")):
        warnings.append("Live join lookup cap was reached before all missing rows were resolved.")
    if any(_safe_text(row.get("denominator_status")).upper() == "PARTIAL_DENOMINATOR" for row in summary_df.to_dict("records")):
        warnings.append("Some summary rows only have a partial denominator.")
    if any(_safe_text(row.get("denominator_status")).upper() == "MISSING_DENOMINATOR" for row in summary_df.to_dict("records")):
        warnings.append("Some summary rows are missing a denominator.")

    summary_json_payload = {
        "status": "SUCCESS_WITH_WARNINGS" if warnings else "SUCCESS",
        "date_from": date_from or "",
        "date_to": date_to or "",
        "summary_rows": int(len(summary_df.index)),
        "generated_at": utc_now(),
        "output_paths": {
            "monthly_orders_detail_csv": str(orders_path),
            "monthly_returns_detail_csv": str(returns_path),
            "monthly_summary_csv": str(summary_path),
            "monthly_summary_json": str(summary_json_path),
            "monthly_run_summary_json": str(run_summary_path),
        },
    }
    _write_json(summary_json_path, summary_json_payload)

    run_summary_payload = _summary_json_from_frame(
        summary_df,
        date_from,
        date_to,
        orders_rows=int(len(orders_df.index)),
        returns_rows=int(len(returns_df.index)),
        customer_return_rows=int(returns_df["return_source"].fillna("").astype(str).eq("customer_return").sum()) if not returns_df.empty and "return_source" in returns_df.columns else 0,
        courier_return_rows=int(returns_df["return_source"].fillna("").astype(str).eq("courier_return").sum()) if not returns_df.empty and "return_source" in returns_df.columns else 0,
        joined_rows=joined_return_rows,
        warnings=warnings,
        output_paths=summary_json_payload["output_paths"],
    )
    _write_json(run_summary_path, run_summary_payload)

    return {
        **run_summary_payload,
        "status": "SUCCESS_WITH_WARNINGS" if warnings else "SUCCESS",
        "warnings": warnings,
    }


def load_monthly_output_frames() -> dict[str, pd.DataFrame]:
    config = load_config()
    return {
        "orders": _read_csv_frame(config.output_dir / MONTHLY_ORDERS_DETAIL_FILENAME, ORDER_DETAIL_COLUMNS),
        "returns": _read_csv_frame(config.output_dir / MONTHLY_RETURNS_DETAIL_FILENAME, RETURN_DETAIL_COLUMNS),
        "summary": _read_csv_frame(config.output_dir / MONTHLY_SUMMARY_FILENAME, SUMMARY_COLUMNS),
    }


def load_monthly_output_json() -> dict[str, Any] | None:
    path = load_config().output_dir / MONTHLY_RUN_SUMMARY_JSON_FILENAME
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None
    return payload if isinstance(payload, dict) else None
