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
RETURN_EVENT_DETAIL_FILENAME = "api_return_event_detail.csv"
RETURN_EVENT_SUMMARY_FILENAME = "api_return_event_fsn_sku_summary.csv"
SALES_COHORT_ORDER_DETAIL_FILENAME = "api_sales_cohort_order_detail.csv"
SALES_COHORT_SUMMARY_FILENAME = "api_sales_cohort_fsn_sku_summary.csv"
MONTHLY_SUMMARY_FILENAME = "api_monthly_fsn_sku_summary.csv"
MONTHLY_SUMMARY_JSON_FILENAME = "api_monthly_fsn_sku_summary.json"
MONTHLY_RUN_SUMMARY_JSON_FILENAME = "api_monthly_sync_run_summary.json"
JOIN_CACHE_FILENAME = "api_order_item_join_cache.csv"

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

JOIN_CACHE_COLUMNS = [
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
    "fetched_at",
    "join_status",
]

RETURN_EVENT_SUMMARY_COLUMNS = [
    "fsn",
    "sku",
    "product_title",
    "customer_return_count",
    "courier_return_count",
    "total_return_count",
    "comments_count",
    "top_customer_return_reason",
    "top_customer_return_sub_reason",
    "top_courier_return_reason",
    "top_courier_return_sub_reason",
    "sample_comment_available",
    "return_event_status",
    "denominator_status",
    "date_from",
    "date_to",
    "calculated_at",
]

SALES_COHORT_SUMMARY_COLUMNS = [
    "fsn",
    "sku",
    "product_title",
    "listing_id",
    "order_item_count",
    "ordered_qty",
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
    "cohort_status",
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

SUMMARY_COLUMNS = [
    "view_type",
    "rate_semantics",
    "denominator_basis",
    "fsn",
    "sku",
    "product_title",
    "listing_id",
    "order_item_count",
    "ordered_qty",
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
    "return_event_status",
    "cohort_status",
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


def _safe_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    text = _safe_text(value).lower()
    if text in {"true", "1", "yes", "y"}:
        return True
    if text in {"false", "0", "no", "n", ""}:
        return False
    return False


def _pick(payload: dict[str, Any], *names: str) -> Any:
    for name in names:
        if name in payload:
            return payload.get(name)
    return None


def _find_first_value(payload: Any, names: tuple[str, ...]) -> Any:
    if isinstance(payload, dict):
        for name in names:
            if name in payload and payload.get(name) not in (None, ""):
                return payload.get(name)
        for value in payload.values():
            found = _find_first_value(value, names)
            if found not in (None, ""):
                return found
    elif isinstance(payload, list):
        for item in payload:
            found = _find_first_value(item, names)
            if found not in (None, ""):
                return found
    return None


def _pagination_metadata(payload: Any) -> dict[str, Any]:
    next_url = _safe_text(_find_first_value(payload, ("nextUrl", "nextPageUrl", "nextPageURL", "next_url", "next_page_url")))
    has_more = _safe_bool(_find_first_value(payload, ("hasMore", "has_more", "moreAvailable", "more_available")))
    page_token = _safe_text(
        _find_first_value(payload, ("nextPageToken", "nextToken", "pageToken", "paginationToken", "cursor", "page_token"))
    )
    pagination_mode = "next_url" if next_url else "page_token" if page_token else "single_page"
    return {
        "next_url": next_url,
        "has_more": has_more,
        "page_token": page_token,
        "pagination_mode": pagination_mode,
    }


def _inject_pagination_token(body: dict[str, Any], token: str) -> dict[str, Any]:
    if not token:
        return dict(body)
    request_body = json.loads(json.dumps(body))
    pagination = request_body.get("pagination")
    if not isinstance(pagination, dict):
        pagination = {}
        request_body["pagination"] = pagination
    for key in ("pageToken", "nextPageToken", "paginationToken", "cursor"):
        pagination[key] = token
    return request_body


def _resolve_next_url(base_path: str, next_url: str) -> str:
    if not next_url:
        return ""
    if next_url.startswith("http://") or next_url.startswith("https://"):
        return next_url
    if next_url.startswith("/sellers/v2/"):
        return next_url
    if base_path.startswith("/sellers/v2/") and next_url.startswith("/"):
        return "/sellers/v2" + next_url
    return next_url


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


def _join_cache_path() -> Path:
    return load_config().output_dir / JOIN_CACHE_FILENAME


def _read_join_cache_frame() -> pd.DataFrame:
    return _read_csv_frame(_join_cache_path(), JOIN_CACHE_COLUMNS)


def _join_cache_lookup_map(cache_frame: pd.DataFrame) -> dict[str, dict[str, Any]]:
    if cache_frame.empty or "order_item_id" not in cache_frame.columns:
        return {}
    lookup: dict[str, dict[str, Any]] = {}
    for _, row in cache_frame.iterrows():
        order_item_id = _safe_text(row.get("order_item_id"))
        if not order_item_id:
            continue
        lookup[order_item_id] = {column: row.get(column) for column in JOIN_CACHE_COLUMNS}
    return lookup


def _normalize_join_cache_row(order_item_id: str, fields: dict[str, Any], join_status: str) -> dict[str, Any]:
    return {
        "order_item_id": _safe_text(order_item_id),
        "order_id": _safe_text(fields.get("order_id")),
        "shipment_id": _safe_text(fields.get("shipment_id")),
        "sku": _safe_text(fields.get("sku")),
        "fsn": _safe_text(fields.get("fsn")),
        "listing_id": _safe_text(fields.get("listing_id")),
        "product_title": _safe_text(fields.get("product_title")),
        "order_status": _safe_text(fields.get("order_status")),
        "shipment_status": _safe_text(fields.get("shipment_status")),
        "courier_return": _safe_text(fields.get("courier_return")),
        "fetched_at": utc_now(),
        "join_status": join_status,
    }


def _dedupe_join_cache_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    deduped: dict[str, dict[str, Any]] = {}
    for row in rows:
        order_item_id = _safe_text(row.get("order_item_id"))
        if not order_item_id:
            continue
        deduped[order_item_id] = row
    return list(deduped.values())


def _write_join_cache_rows(rows: list[dict[str, Any]]) -> Path:
    path = _join_cache_path()
    _write_csv(_dedupe_join_cache_rows(rows), path, JOIN_CACHE_COLUMNS)
    return path


def _safe_error_message(value: Any) -> str:
    text = _safe_text(value).strip()
    if not text:
        return ""
    return " ".join(text.split())[:240]


def _pagination_stop_reason(diagnostics: dict[str, Any], warnings: list[str] | None = None) -> str:
    stopped_because = _safe_text(diagnostics.get("stopped_because")).strip().upper()
    if stopped_because:
        return stopped_because
    safe_error = _safe_text(diagnostics.get("last_safe_error")).lower()
    if "request cap reached for this run" in safe_error:
        return "STOPPED_AT_REQUEST_BUDGET"
    if _safe_bool(diagnostics.get("cap_reached")):
        return "STOPPED_AT_PAGE_CAP"
    if _safe_bool(diagnostics.get("fetch_complete")):
        return "COMPLETE_NO_MORE_PAGES"
    if _safe_bool(diagnostics.get("has_more_seen")) and not _safe_bool(diagnostics.get("next_url_seen")):
        return "NEXT_URL_MISSING_WHILE_HAS_MORE"
    if _safe_int(diagnostics.get("rows_fetched")) == 0:
        return "EMPTY_FIRST_PAGE"
    if warnings and any("request cap reached for this run" in _safe_text(warning).lower() for warning in warnings):
        return "STOPPED_AT_REQUEST_BUDGET"
    if warnings and any("partial fetch" in _safe_text(warning).lower() for warning in warnings):
        return "API_ERROR_AFTER_PARTIAL_FETCH"
    return "UNKNOWN_STOP_REASON"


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


def _dedupe_rows(rows: list[dict[str, Any]], primary_key: str, fallback_fields: tuple[str, ...] = ()) -> list[dict[str, Any]]:
    seen_primary: set[str] = set()
    seen_fallback: set[tuple[str, ...]] = set()
    deduped: list[dict[str, Any]] = []
    for row in rows:
        primary_value = _safe_text(row.get(primary_key))
        if primary_value:
            if primary_value in seen_primary:
                continue
            seen_primary.add(primary_value)
            deduped.append(row)
            continue
        fallback = tuple(_safe_text(row.get(field)) for field in fallback_fields if field)
        if not fallback:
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
) -> tuple[list[dict[str, Any]], dict[str, Any], list[str]]:
    rows: list[dict[str, Any]] = []
    warnings: list[str] = []
    diagnostics = {
        "endpoint": path,
        "pages_requested": 0,
        "pages_fetched": 0,
        "rows_fetched": 0,
        "has_more_seen": False,
        "next_url_seen": False,
        "cap_reached": False,
        "fetch_complete": False,
        "pagination_mode": "single_page",
        "last_http_status": None,
        "last_safe_error": "",
        "stopped_because": "",
        "last_request_was_next_url": False,
    }
    next_url: str | None = None
    next_token: str = ""
    request_json = dict(initial_json_body or {})
    request_params = dict(initial_params or {})
    source_label = path
    stop_reason = ""
    last_request_was_next_url = False

    for page_number in range(1, max(1, max_pages) + 1):
        diagnostics["pages_requested"] += 1
        last_request_was_next_url = False
        if page_number == 1:
            result = client.request(method, path, params=request_params or None, json_body=request_json or None)
        else:
            if next_url:
                last_request_was_next_url = True
                result = client.get(_resolve_next_url(path, next_url))
            elif next_token:
                if method.upper() == "POST":
                    result = client.request(method, path, json_body=_inject_pagination_token(request_json, next_token))
                else:
                    token_params = dict(request_params)
                    token_params.update({"pageToken": next_token, "nextPageToken": next_token, "paginationToken": next_token, "cursor": next_token})
                    result = client.request(method, path, params=token_params)
            else:
                stop_reason = "UNKNOWN_STOP_REASON"
                break
        diagnostics["last_request_was_next_url"] = last_request_was_next_url

        payload = result.get("data")
        diagnostics["last_http_status"] = result.get("http_status")
        if result.get("status") != "READY":
            diagnostics["last_safe_error"] = _safe_error_message(result.get("message"))
        if method.upper() == "POST":
            page_records = _flatten_order_item_records(payload)
        else:
            page_records = _flatten_return_records(payload)

        if result.get("status") != "READY" and not page_records:
            safe_error = diagnostics["last_safe_error"].lower()
            if diagnostics["pages_fetched"] == 0 and not rows:
                stop_reason = "EMPTY_FIRST_PAGE"
            elif "request cap reached for this run" in safe_error:
                stop_reason = "STOPPED_AT_REQUEST_BUDGET"
            elif last_request_was_next_url:
                stop_reason = "NEXT_URL_FAILED"
            else:
                stop_reason = "API_ERROR_AFTER_PARTIAL_FETCH"
            warnings.append(f"{source_label} fetch ended before completion in read-only monthly sync.")
            break

        diagnostics["pages_fetched"] += 1
        diagnostics["rows_fetched"] += len(page_records)
        rows.extend(page_records)

        pagination = _pagination_metadata(payload)
        diagnostics["has_more_seen"] = diagnostics["has_more_seen"] or pagination["has_more"]
        diagnostics["next_url_seen"] = diagnostics["next_url_seen"] or bool(pagination["next_url"])
        diagnostics["pagination_mode"] = pagination["pagination_mode"] if diagnostics["pagination_mode"] == "single_page" else diagnostics["pagination_mode"]
        next_url = pagination["next_url"]
        next_token = pagination["page_token"]

        if pagination["has_more"] and not next_url and not next_token:
            warnings.append("hasMore true but nextUrl missing; fetch may be incomplete.")
            stop_reason = "NEXT_URL_MISSING_WHILE_HAS_MORE"
            break

        if not next_url and not next_token:
            if page_number == 1 and diagnostics["rows_fetched"] == 0:
                stop_reason = "EMPTY_FIRST_PAGE"
            else:
                stop_reason = "COMPLETE_NO_MORE_PAGES" if not pagination["has_more"] else "UNKNOWN_STOP_REASON"
                if not pagination["has_more"]:
                    diagnostics["fetch_complete"] = True
            break

        if page_number >= max(1, max_pages):
            diagnostics["cap_reached"] = True
            stop_reason = "STOPPED_AT_PAGE_CAP"
            break

        if page_number == 1 and pagination["pagination_mode"] != "single_page":
            diagnostics["pagination_mode"] = pagination["pagination_mode"]

    if not stop_reason:
        if diagnostics["cap_reached"]:
            stop_reason = "STOPPED_AT_PAGE_CAP"
        elif diagnostics["fetch_complete"]:
            stop_reason = "COMPLETE_NO_MORE_PAGES"
        elif diagnostics["pages_fetched"] == 0:
            stop_reason = "EMPTY_FIRST_PAGE"
        else:
            stop_reason = "UNKNOWN_STOP_REASON"
    diagnostics["stopped_because"] = stop_reason
    if diagnostics["cap_reached"]:
        warnings.append(f"Maximum page cap of {max_pages} reached for {source_label}.")
    diagnostics["fetch_complete"] = diagnostics["stopped_because"] == "COMPLETE_NO_MORE_PAGES"
    return rows, diagnostics, warnings


def _extract_order_search_rows(
    date_from: str | None,
    date_to: str | None,
    max_pages: int,
    page_size: int,
) -> tuple[list[dict[str, Any]], dict[str, Any], list[str]]:
    client = FlipkartApiClient()
    safe_page_size = _safe_page_size(page_size, 20)
    raw_rows, diagnostics, warnings = _read_only_paginated_fetch(
        client,
        method="POST",
        path="/sellers/v2/orders/search",
        initial_json_body=_order_request_body(date_from, date_to, safe_page_size),
        max_pages=max_pages,
    )
    normalized_rows: list[dict[str, Any]] = []
    for row in raw_rows:
        normalized = _normalize_order_row(row)
        if normalized:
            normalized_rows.append(normalized)
    deduped_rows = _dedupe_rows(normalized_rows, "order_item_id")
    diagnostics.update(
        {
            "rows_fetched": len(normalized_rows),
            "rows_returned": len(deduped_rows),
            "pagination_mode": diagnostics.get("pagination_mode") or "single_page",
        }
    )
    return deduped_rows, diagnostics, warnings


def _extract_return_rows(
    source: str,
    date_from: str | None,
    date_to: str | None,
    max_pages: int,
    page_size: int,
) -> tuple[list[dict[str, Any]], dict[str, Any], list[str]]:
    client = FlipkartApiClient()
    safe_page_size = _safe_page_size(page_size, 25)
    raw_rows, diagnostics, warnings = _read_only_paginated_fetch(
        client,
        method="GET",
        path="/sellers/v2/returns",
        initial_params=_return_request_params(source, date_from, date_to, safe_page_size),
        max_pages=max_pages,
    )
    normalized_rows: list[dict[str, Any]] = []
    for row in raw_rows:
        normalized = _normalize_return_row(source, row)
        if normalized:
            normalized_rows.append(normalized)
    deduped_rows = _dedupe_rows(
        normalized_rows,
        "return_id",
        fallback_fields=("return_source", "order_item_id", "order_id", "tracking_id", "return_reason"),
    )
    diagnostics.update(
        {
            "rows_fetched": len(normalized_rows),
            "rows_returned": len(deduped_rows),
            "pagination_mode": diagnostics.get("pagination_mode") or "single_page",
        }
    )
    return deduped_rows, diagnostics, warnings


def sync_orders_for_date_range(date_from: str | None, date_to: str | None, max_pages: int = 25, page_size: int = 20) -> pd.DataFrame:
    rows, _diagnostics, _warnings = _extract_order_search_rows(date_from, date_to, max_pages=max_pages, page_size=page_size)
    frame = pd.DataFrame(rows, columns=ORDER_DETAIL_COLUMNS)
    if frame.empty:
        return pd.DataFrame(columns=ORDER_DETAIL_COLUMNS)
    return frame[ORDER_DETAIL_COLUMNS].copy()


def sync_returns_for_date_range(date_from: str | None, date_to: str | None, max_pages: int = 25, page_size: int = 25) -> pd.DataFrame:
    customer_rows, _customer_diag, _customer_warnings = _extract_return_rows("customer_return", date_from, date_to, max_pages=max_pages, page_size=page_size)
    courier_rows, _courier_diag, _courier_warnings = _extract_return_rows("courier_return", date_from, date_to, max_pages=max_pages, page_size=page_size)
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


def join_returns_to_orders(
    orders_df: pd.DataFrame,
    returns_df: pd.DataFrame,
    max_join_lookups: int = 10,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    diagnostics = {
        "distinct_return_order_item_ids": 0,
        "order_item_ids_already_in_orders": 0,
        "order_item_ids_from_cache": 0,
        "distinct_order_item_join_required": 0,
        "distinct_order_item_join_completed": 0,
        "join_cache_hit_count": 0,
        "live_join_lookups_attempted": 0,
        "live_join_success_count": 0,
        "live_join_missing_count": 0,
        "return_rows_needing_join": 0,
        "join_lookups_attempted": 0,
        "join_success_count": 0,
        "join_missing_count": 0,
        "join_cap_reached": False,
        "max_join_lookups": max(0, int(max_join_lookups or 0)),
    }
    if returns_df.empty:
        return pd.DataFrame(columns=RETURN_DETAIL_COLUMNS), diagnostics

    order_lookup = _order_lookup_map(orders_df)
    cache_frame = _read_join_cache_frame()
    cache_lookup = _join_cache_lookup_map(cache_frame)
    joined_rows: list[dict[str, Any]] = []
    live_lookup_cap = diagnostics["max_join_lookups"]
    distinct_return_order_item_ids: list[str] = []
    seen_return_ids: set[str] = set()
    for _, row in returns_df.iterrows():
        order_item_id = _safe_text(row.get("order_item_id"))
        if order_item_id and order_item_id not in seen_return_ids:
            seen_return_ids.add(order_item_id)
            distinct_return_order_item_ids.append(order_item_id)

    order_item_ids_already_in_orders = [order_item_id for order_item_id in distinct_return_order_item_ids if order_item_id in order_lookup]
    order_item_ids_from_cache = [order_item_id for order_item_id in distinct_return_order_item_ids if order_item_id not in order_lookup and order_item_id in cache_lookup]
    cache_resolved_ids = [
        order_item_id
        for order_item_id in order_item_ids_from_cache
        if any(
            _safe_text(cache_lookup[order_item_id].get(column))
            for column in ("order_id", "shipment_id", "sku", "fsn", "listing_id", "product_title", "order_status", "shipment_status", "courier_return")
        )
    ]
    all_live_lookup_candidates = [
        order_item_id
        for order_item_id in distinct_return_order_item_ids
        if order_item_id not in order_lookup and order_item_id not in cache_lookup
    ]
    live_lookup_targets = all_live_lookup_candidates[:live_lookup_cap] if live_lookup_cap > 0 else []
    live_lookup_target_set = set(live_lookup_targets)
    live_lookup_results: dict[str, dict[str, Any]] = {}
    cache_rows_to_write: list[dict[str, Any]] = []

    for order_item_id in live_lookup_targets:
        diagnostics["live_join_lookups_attempted"] += 1
        diagnostics["join_lookups_attempted"] = diagnostics["live_join_lookups_attempted"]
        live_result = lookup_order_item(order_item_id)
        fields = live_result.get("fields") or {}
        normalized_fields = {
            "order_id": _safe_text(fields.get("order_id")),
            "shipment_id": _safe_text(fields.get("shipment_id")),
            "sku": _safe_text(fields.get("sku")),
            "fsn": _safe_text(fields.get("fsn")),
            "listing_id": _safe_text(fields.get("listing_id")),
            "product_title": _safe_text(fields.get("product_title")),
            "order_status": _safe_text(fields.get("order_status")),
            "shipment_status": _safe_text(fields.get("shipment_status")),
            "courier_return": _safe_text(fields.get("courier_return")),
        }
        join_status = "LIVE_LOOKUP_HIT" if any(normalized_fields.values()) else "LIVE_LOOKUP_EMPTY"
        live_lookup_results[order_item_id] = {
            **normalized_fields,
            "join_status": join_status,
        }
        cache_rows_to_write.append(_normalize_join_cache_row(order_item_id, normalized_fields, join_status))
        if join_status == "LIVE_LOOKUP_HIT":
            diagnostics["live_join_success_count"] += 1
        else:
            diagnostics["live_join_missing_count"] += 1

    diagnostics["join_cap_reached"] = len(all_live_lookup_candidates) > len(live_lookup_targets)

    required_join_ids = [order_item_id for order_item_id in distinct_return_order_item_ids if order_item_id not in order_lookup]
    diagnostics["distinct_return_order_item_ids"] = len(distinct_return_order_item_ids)
    diagnostics["order_item_ids_already_in_orders"] = len(order_item_ids_already_in_orders)
    diagnostics["order_item_ids_from_cache"] = len(order_item_ids_from_cache)
    diagnostics["distinct_order_item_join_required"] = len(required_join_ids)
    diagnostics["join_cache_hit_count"] = len(order_item_ids_from_cache)
    diagnostics["distinct_order_item_join_completed"] = len(cache_resolved_ids) + diagnostics["live_join_success_count"]
    diagnostics["join_success_count"] = diagnostics["distinct_order_item_join_completed"]
    diagnostics["join_missing_count"] = max(0, diagnostics["distinct_order_item_join_required"] - diagnostics["distinct_order_item_join_completed"])
    diagnostics["live_join_missing_count"] = diagnostics["join_missing_count"]

    cache_rows_to_write = cache_frame.to_dict("records") + cache_rows_to_write
    if cache_rows_to_write:
        _write_join_cache_rows(cache_rows_to_write)

    for _, row in returns_df.iterrows():
        merged = row.to_dict()
        order_item_id = _safe_text(merged.get("order_item_id"))
        missing_order_fields = any(
            not _safe_text(merged.get(column))
            for column in ("order_id", "shipment_id", "sku", "fsn", "listing_id", "product_title", "order_status", "shipment_status", "courier_return")
        )
        if order_item_id and missing_order_fields:
            diagnostics["return_rows_needing_join"] += 1

        join_status = "MISSING_ORDER_ITEM_ID"
        order_row = order_lookup.get(order_item_id) if order_item_id else None

        if order_row:
            for column in ("order_id", "shipment_id", "sku", "fsn", "listing_id", "product_title", "order_status", "shipment_status", "courier_return"):
                if not _safe_text(merged.get(column)):
                    merged[column] = order_row.get(column, "")
            join_status = "ORDER_JOINED"
        elif order_item_id in cache_lookup:
            cache_row = cache_lookup[order_item_id]
            for column in ("order_id", "shipment_id", "sku", "fsn", "listing_id", "product_title", "order_status", "shipment_status", "courier_return"):
                if not _safe_text(merged.get(column)) and _safe_text(cache_row.get(column)):
                    merged[column] = cache_row.get(column, "")
            join_status = "CACHE_HIT" if any(_safe_text(cache_row.get(column)) for column in ("order_id", "sku", "fsn", "listing_id", "product_title", "order_status", "shipment_status", "courier_return")) else "CACHE_EMPTY"
        elif order_item_id in live_lookup_results:
            live_row = live_lookup_results[order_item_id]
            for column in ("order_id", "shipment_id", "sku", "fsn", "listing_id", "product_title", "order_status", "shipment_status", "courier_return"):
                if not _safe_text(merged.get(column)) and _safe_text(live_row.get(column)):
                    merged[column] = live_row.get(column, "")
            join_status = live_row.get("join_status", "LIVE_LOOKUP_EMPTY")
        elif order_item_id:
            join_status = "LIVE_LOOKUP_LIMIT_REACHED" if order_item_id in all_live_lookup_candidates and order_item_id not in live_lookup_target_set else "MISSING_ORDER_ITEM_ID"
        else:
            join_status = "MISSING_ORDER_ITEM_ID"

        merged["join_status"] = join_status
        for column in RETURN_DETAIL_COLUMNS:
            if column not in merged:
                merged[column] = ""
        joined_rows.append({column: merged.get(column, "") for column in RETURN_DETAIL_COLUMNS})

    return pd.DataFrame(joined_rows, columns=RETURN_DETAIL_COLUMNS), diagnostics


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


def _group_orders_by_key(orders_df: pd.DataFrame) -> dict[tuple[str, str, str, str], list[dict[str, Any]]]:
    grouped: dict[tuple[str, str, str, str], list[dict[str, Any]]] = {}
    for row in orders_df.to_dict("records") if not orders_df.empty else []:
        grouped.setdefault(_group_key(row), []).append(row)
    return grouped


def _group_returns_by_key(returns_df: pd.DataFrame) -> dict[tuple[str, str, str, str], list[dict[str, Any]]]:
    grouped: dict[tuple[str, str, str, str], list[dict[str, Any]]] = {}
    for row in returns_df.to_dict("records") if not returns_df.empty else []:
        grouped.setdefault(_group_key(row), []).append(row)
    return grouped


def _return_event_summary_frame(returns_df: pd.DataFrame, date_from: str | None, date_to: str | None) -> pd.DataFrame:
    if returns_df.empty:
        return pd.DataFrame(columns=RETURN_EVENT_SUMMARY_COLUMNS)

    grouped_returns = _group_returns_by_key(returns_df)
    calculated_at = utc_now()
    summary_rows: list[dict[str, Any]] = []

    for key in sorted(grouped_returns):
        return_group = grouped_returns[key]
        customer_rows = [row for row in return_group if _safe_text(row.get("return_source")) == "customer_return"]
        courier_rows = [row for row in return_group if _safe_text(row.get("return_source")) == "courier_return"]
        comments_count = sum(1 for row in return_group if bool(row.get("comments_present")))
        summary_rows.append(
            {
                "fsn": key[0],
                "sku": key[1],
                "product_title": key[2] or _top_value(return_group, "product_title"),
                "customer_return_count": len(customer_rows),
                "courier_return_count": len(courier_rows),
                "total_return_count": len(return_group),
                "comments_count": comments_count,
                "top_customer_return_reason": _top_value(customer_rows, "return_reason"),
                "top_customer_return_sub_reason": _top_value(customer_rows, "return_sub_reason"),
                "top_courier_return_reason": _top_value(courier_rows, "return_reason"),
                "top_courier_return_sub_reason": _top_value(courier_rows, "return_sub_reason"),
                "sample_comment_available": any(bool(row.get("comments_present")) for row in return_group),
                "return_event_status": "READY",
                "denominator_status": "NOT_APPLICABLE_RETURN_EVENT_VIEW",
                "date_from": date_from or "",
                "date_to": date_to or "",
                "calculated_at": calculated_at,
            }
        )

    frame = pd.DataFrame(summary_rows)
    if frame.empty:
        return pd.DataFrame(columns=RETURN_EVENT_SUMMARY_COLUMNS)
    for column in RETURN_EVENT_SUMMARY_COLUMNS:
        if column not in frame.columns:
            frame[column] = ""
    return frame[RETURN_EVENT_SUMMARY_COLUMNS].copy()


def _sales_cohort_detail_frame(orders_df: pd.DataFrame, returns_df: pd.DataFrame) -> pd.DataFrame:
    if orders_df.empty:
        return pd.DataFrame(columns=list(ORDER_DETAIL_COLUMNS) + ["customer_return_count", "courier_return_count", "total_return_count", "return_join_status"])

    return_lookup: dict[str, dict[str, int]] = {}
    if not returns_df.empty and "order_item_id" in returns_df.columns:
        for order_item_id, group in returns_df.groupby(returns_df["order_item_id"].fillna("").astype(str)):
            if not order_item_id:
                continue
            customer_count = int((group["return_source"].fillna("").astype(str) == "customer_return").sum()) if "return_source" in group.columns else 0
            courier_count = int((group["return_source"].fillna("").astype(str) == "courier_return").sum()) if "return_source" in group.columns else 0
            return_lookup[order_item_id] = {
                "customer_return_count": customer_count,
                "courier_return_count": courier_count,
                "total_return_count": customer_count + courier_count,
            }

    detail_rows: list[dict[str, Any]] = []
    for row in orders_df.to_dict("records"):
        order_item_id = _safe_text(row.get("order_item_id"))
        attached = return_lookup.get(order_item_id, {})
        detail_rows.append(
            {
                **{column: row.get(column, "") for column in ORDER_DETAIL_COLUMNS},
                "customer_return_count": attached.get("customer_return_count", 0),
                "courier_return_count": attached.get("courier_return_count", 0),
                "total_return_count": attached.get("total_return_count", 0),
                "return_join_status": "RETURN_ATTACHED" if attached else "NO_RETURN_ATTACHED",
            }
        )

    frame = pd.DataFrame(detail_rows)
    for column in list(ORDER_DETAIL_COLUMNS) + ["customer_return_count", "courier_return_count", "total_return_count", "return_join_status"]:
        if column not in frame.columns:
            frame[column] = ""
    return frame[list(ORDER_DETAIL_COLUMNS) + ["customer_return_count", "courier_return_count", "total_return_count", "return_join_status"]].copy()


def _sales_cohort_summary_frame(
    orders_df: pd.DataFrame,
    returns_df: pd.DataFrame,
    date_from: str | None,
    date_to: str | None,
) -> pd.DataFrame:
    if returns_df.empty and orders_df.empty:
        return pd.DataFrame(columns=SALES_COHORT_SUMMARY_COLUMNS)

    grouped_orders = _group_orders_by_key(orders_df)
    grouped_returns = _group_returns_by_key(returns_df)
    calculated_at = utc_now()
    summary_rows: list[dict[str, Any]] = []

    all_keys = sorted(set(grouped_orders) | set(grouped_returns))
    for key in all_keys:
        order_group = grouped_orders.get(key, [])
        return_group = grouped_returns.get(key, [])
        customer_rows = [row for row in return_group if _safe_text(row.get("return_source")) == "customer_return"]
        courier_rows = [row for row in return_group if _safe_text(row.get("return_source")) == "courier_return"]

        ordered_qty = round(sum(_row_quantity(row) for row in order_group), 3)
        order_item_ids = {_safe_text(row.get("order_item_id")) for row in order_group if _safe_text(row.get("order_item_id"))}
        order_item_count = len(order_item_ids)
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
            denominator_status = "PARTIAL_DENOMINATOR" if denominator_qty > 0 else "MISSING_DENOMINATOR"

        customer_return_count = len(customer_rows)
        courier_return_count = len(courier_rows)
        total_return_count = len(return_group)
        customer_return_qty = customer_return_count
        courier_return_qty = courier_return_count
        total_return_qty = total_return_count
        rates_ready = denominator_status == "READY" and denominator_qty > 0
        customer_return_rate = round(customer_return_qty / denominator_qty, 6) if rates_ready else None
        courier_return_rate = round(courier_return_qty / denominator_qty, 6) if rates_ready else None
        total_return_rate = round(total_return_qty / denominator_qty, 6) if rates_ready else None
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
                "order_item_count": order_item_count,
                "ordered_qty": ordered_qty,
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
                "cohort_status": denominator_status,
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
        return pd.DataFrame(columns=SALES_COHORT_SUMMARY_COLUMNS)
    for column in SALES_COHORT_SUMMARY_COLUMNS:
        if column not in frame.columns:
            frame[column] = ""
    return frame[SALES_COHORT_SUMMARY_COLUMNS].copy()


def _augment_return_event_summary(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return pd.DataFrame(columns=SUMMARY_COLUMNS)
    augmented = frame.copy()
    augmented["view_type"] = "RETURN_EVENT"
    augmented["rate_semantics"] = "RETURN_EVENT_COUNTS_ONLY"
    augmented["denominator_basis"] = "NOT_APPLICABLE"
    for column in (
        "listing_id",
        "order_item_count",
        "ordered_qty",
        "delivered_or_fulfilled_qty",
        "cancelled_qty",
        "customer_return_qty",
        "courier_return_qty",
        "total_return_qty",
        "customer_return_rate",
        "courier_return_rate",
        "total_return_rate",
        "customer_return_risk_level",
        "courier_return_risk_level",
        "total_return_pressure_level",
        "cogs_status",
        "google_demand_status",
        "pnl_status",
        "suggested_action",
        "action_reason",
        "cohort_status",
    ):
        if column not in augmented.columns:
            augmented[column] = ""
    return augmented


def _augment_sales_cohort_summary(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return pd.DataFrame(columns=SUMMARY_COLUMNS)
    augmented = frame.copy()
    augmented["view_type"] = "SALES_COHORT"
    augmented["rate_semantics"] = "TRUE_COHORT_RATE_WHERE_DENOMINATOR_READY"
    augmented["denominator_basis"] = "ORDER_DATE_ORDER_ITEMS"
    if "cohort_status" not in augmented.columns:
        augmented["cohort_status"] = augmented.get("denominator_status", "")
    return augmented


def build_monthly_summary_frames(
    orders_df: pd.DataFrame,
    returns_df: pd.DataFrame,
    date_from: str | None,
    date_to: str | None,
) -> dict[str, pd.DataFrame]:
    return_event_summary = _return_event_summary_frame(returns_df, date_from, date_to)
    sales_cohort_summary = _sales_cohort_summary_frame(orders_df, returns_df, date_from, date_to)
    combined = pd.concat(
        [_augment_return_event_summary(return_event_summary), _augment_sales_cohort_summary(sales_cohort_summary)],
        ignore_index=True,
        sort=False,
    )
    if combined.empty:
        combined = pd.DataFrame(columns=SUMMARY_COLUMNS)
    for column in SUMMARY_COLUMNS:
        if column not in combined.columns:
            combined[column] = ""
    return {
        "return_event_summary": return_event_summary,
        "sales_cohort_summary": sales_cohort_summary,
        "combined_summary": combined[SUMMARY_COLUMNS].copy(),
    }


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


def _compute_completeness_status(pagination_diagnostics: dict[str, Any], join_diagnostics: dict[str, Any], warnings: list[str]) -> str:
    order_stop = _safe_text(pagination_diagnostics.get("order_pagination_stop_reason")).strip().upper()
    customer_stop = _safe_text(pagination_diagnostics.get("customer_return_pagination_stop_reason")).strip().upper()
    courier_stop = _safe_text(pagination_diagnostics.get("courier_return_pagination_stop_reason")).strip().upper()
    if not order_stop or not customer_stop or not courier_stop:
        return "PARTIAL_UNKNOWN"

    if order_stop == "COMPLETE_NO_MORE_PAGES" and customer_stop == "COMPLETE_NO_MORE_PAGES" and courier_stop == "COMPLETE_NO_MORE_PAGES":
        if not _safe_bool(join_diagnostics.get("join_cap_reached")):
            return "COMPLETE_WITHIN_CAPS"

    if _safe_bool(join_diagnostics.get("join_cap_reached")):
        return "PARTIAL_JOIN_CAP_REACHED"
    if order_stop == "STOPPED_AT_PAGE_CAP":
        return "PARTIAL_ORDER_CAP_REACHED"
    if customer_stop == "STOPPED_AT_PAGE_CAP" or courier_stop == "STOPPED_AT_PAGE_CAP":
        return "PARTIAL_RETURN_CAP_REACHED"

    unknown_error_reasons = {
        "UNKNOWN_STOP_REASON",
        "API_ERROR_AFTER_PARTIAL_FETCH",
        "NEXT_URL_FAILED",
        "NEXT_URL_MISSING_WHILE_HAS_MORE",
        "EMPTY_FIRST_PAGE",
    }
    if order_stop in unknown_error_reasons:
        return "PARTIAL_ORDER_PAGINATION_UNCLEAR"
    if customer_stop in unknown_error_reasons or courier_stop in unknown_error_reasons:
        return "PARTIAL_RETURN_PAGINATION_UNCLEAR"
    if any("unresolved" in _safe_text(warning).lower() or "missing" in _safe_text(warning).lower() for warning in warnings):
        return "PARTIAL_UNKNOWN"
    return "PARTIAL_UNKNOWN"


def _return_cap_reached_any(pagination_diagnostics: dict[str, Any]) -> bool:
    return any(_safe_bool(pagination_diagnostics.get(key)) for key in ("customer_return_cap_reached", "courier_return_cap_reached"))


def _source_pagination_diagnostics(source: str, diagnostics: dict[str, Any]) -> dict[str, Any]:
    stopped_because = _safe_text(diagnostics.get("stopped_because")).strip().upper() or _pagination_stop_reason(diagnostics, [])
    return {
        f"{source}_endpoint": _safe_text(diagnostics.get("endpoint")),
        f"{source}_pages_requested": _safe_int(diagnostics.get("pages_requested")),
        f"{source}_pages_fetched": _safe_int(diagnostics.get("pages_fetched")),
        f"{source}_rows_fetched": _safe_int(diagnostics.get("rows_fetched")),
        f"{source}_has_more_seen": _safe_bool(diagnostics.get("has_more_seen")),
        f"{source}_next_url_seen": _safe_bool(diagnostics.get("next_url_seen")),
        f"{source}_last_http_status": diagnostics.get("last_http_status"),
        f"{source}_last_safe_error": _safe_text(diagnostics.get("last_safe_error")),
        f"{source}_stopped_because": stopped_because,
        f"{source}_pagination_stop_reason": stopped_because,
        f"{source}_cap_reached": _safe_bool(diagnostics.get("cap_reached")),
        f"{source}_fetch_complete": _safe_bool(diagnostics.get("fetch_complete")),
        f"{source}_pagination_mode": _safe_text(diagnostics.get("pagination_mode")) or "single_page",
    }


def _denominator_status_distribution(summary_rows: list[dict[str, Any]]) -> dict[str, int]:
    distribution: Counter[str] = Counter()
    for row in summary_rows:
        status = _safe_text(row.get("denominator_status")).strip().upper() or "UNKNOWN"
        distribution[status] += 1
    return dict(sorted(distribution.items()))


def _count_summary_rows_with_denominator_status(summary_rows: list[dict[str, Any]], status: str) -> int:
    target_status = status.upper()
    return sum(1 for row in summary_rows if _safe_text(row.get("denominator_status")).strip().upper() == target_status)


def _summary_json_from_frames(
    return_event_summary_frame: pd.DataFrame,
    sales_cohort_summary_frame: pd.DataFrame,
    combined_summary_frame: pd.DataFrame,
    date_from: str | None,
    date_to: str | None,
    return_event_rows: int,
    sales_cohort_order_rows: int,
    return_rows: int,
    customer_return_rows: int,
    courier_return_rows: int,
    joined_rows: int,
    warnings: list[str],
    output_paths: dict[str, str],
    pagination_diagnostics: dict[str, Any],
    join_diagnostics: dict[str, Any],
    completeness_status: str,
    safety_caps: dict[str, Any],
) -> dict[str, Any]:
    if combined_summary_frame.empty:
        summary_rows = []
    else:
        summary_rows = combined_summary_frame.to_dict("records")

    return_event_summary_rows = [] if return_event_summary_frame.empty else return_event_summary_frame.to_dict("records")
    sales_summary_rows = [] if sales_cohort_summary_frame.empty else sales_cohort_summary_frame.to_dict("records")

    customer_rate_populated = sum(
        1
        for row in sales_summary_rows
        if _safe_float(row.get("customer_return_rate")) is not None
        and _safe_text(row.get("denominator_status")).strip().upper() != "MISSING_DENOMINATOR"
    )
    courier_rate_populated = sum(
        1
        for row in sales_summary_rows
        if _safe_float(row.get("courier_return_rate")) is not None
        and _safe_text(row.get("denominator_status")).strip().upper() != "MISSING_DENOMINATOR"
    )
    ready_denominator_rows = _count_summary_rows_with_denominator_status(sales_summary_rows, "READY")
    partial_denominator_rows = _count_summary_rows_with_denominator_status(sales_summary_rows, "PARTIAL_DENOMINATOR")
    missing_denominator_rows = _count_summary_rows_with_denominator_status(sales_summary_rows, "MISSING_DENOMINATOR")
    denominator_status_distribution = _denominator_status_distribution(sales_summary_rows)
    cogs_pending_count = sum(1 for row in sales_summary_rows if _safe_text(row.get("cogs_status")).upper() == "COGS_PENDING")
    google_demand_pending_count = sum(1 for row in sales_summary_rows if _safe_text(row.get("google_demand_status")).upper() == "GOOGLE_DEMAND_PENDING")
    pnl_unavailable_count = sum(1 for row in sales_summary_rows if _safe_text(row.get("pnl_status")).upper() == "PNL_UNAVAILABLE_REPORTS_API_BLOCKED")
    return_event_comments_count = sum(_safe_int(row.get("comments_count")) for row in return_event_summary_rows)
    payload = {
        "status": "SUCCESS_WITH_WARNINGS" if warnings else "SUCCESS",
        "date_from": date_from or "",
        "date_to": date_to or "",
        "order_rows": sales_cohort_order_rows,
        "return_rows": return_rows,
        "customer_return_rows": customer_return_rows,
        "courier_return_rows": courier_return_rows,
        "joined_return_rows": joined_rows,
        "summary_rows": len(summary_rows),
        "return_event_rows": return_event_rows,
        "return_event_summary_rows": len(return_event_summary_rows),
        "sales_cohort_order_rows": sales_cohort_order_rows,
        "sales_cohort_summary_rows": len(sales_summary_rows),
        "customer_return_rate_populated_count": customer_rate_populated,
        "courier_return_rate_populated_count": courier_rate_populated,
        "ready_denominator_summary_rows": ready_denominator_rows,
        "partial_denominator_summary_rows": partial_denominator_rows,
        "missing_denominator_summary_rows": missing_denominator_rows,
        "missing_denominator_rows": missing_denominator_rows,
        "denominator_status_distribution": denominator_status_distribution,
        "cogs_pending_count": cogs_pending_count,
        "google_demand_pending_count": google_demand_pending_count,
        "pnl_unavailable_count": pnl_unavailable_count,
        "warnings": warnings,
        "output_paths": output_paths,
        "pagination_diagnostics": pagination_diagnostics,
        "join_diagnostics": join_diagnostics,
        "return_event_view": {
            "rows": return_event_rows,
            "summary_rows": len(return_event_summary_rows),
            "comments_count": return_event_comments_count,
            "customer_return_rows": customer_return_rows,
            "courier_return_rows": courier_return_rows,
        },
        "sales_cohort_view": {
            "order_rows": sales_cohort_order_rows,
            "summary_rows": len(sales_summary_rows),
            "customer_return_rate_populated_count": customer_rate_populated,
            "courier_return_rate_populated_count": courier_rate_populated,
        },
        "order_pagination_stop_reason": _safe_text(pagination_diagnostics.get("order_pagination_stop_reason")),
        "customer_return_pagination_stop_reason": _safe_text(pagination_diagnostics.get("customer_return_pagination_stop_reason")),
        "courier_return_pagination_stop_reason": _safe_text(pagination_diagnostics.get("courier_return_pagination_stop_reason")),
        "order_last_http_status": pagination_diagnostics.get("order_last_http_status"),
        "customer_return_last_http_status": pagination_diagnostics.get("customer_return_last_http_status"),
        "courier_return_last_http_status": pagination_diagnostics.get("courier_return_last_http_status"),
        "order_last_safe_error": _safe_text(pagination_diagnostics.get("order_last_safe_error")),
        "customer_return_last_safe_error": _safe_text(pagination_diagnostics.get("customer_return_last_safe_error")),
        "courier_return_last_safe_error": _safe_text(pagination_diagnostics.get("courier_return_last_safe_error")),
        "return_cap_reached_any": _return_cap_reached_any(pagination_diagnostics),
        "join_cap_reached": _safe_bool(join_diagnostics.get("join_cap_reached")),
        "distinct_order_item_join_required": _safe_int(join_diagnostics.get("distinct_order_item_join_required")),
        "distinct_order_item_join_completed": _safe_int(join_diagnostics.get("distinct_order_item_join_completed")),
        "completeness_status": completeness_status,
        "semantic_warning": "Return Event View and Sales Cohort View answer different business questions.",
        "denominator_metrics": {
            "summary_rows": len(sales_summary_rows),
            "ready_denominator_summary_rows": ready_denominator_rows,
            "partial_denominator_summary_rows": partial_denominator_rows,
            "missing_denominator_summary_rows": missing_denominator_rows,
            "customer_return_rate_populated_count": customer_rate_populated,
            "courier_return_rate_populated_count": courier_rate_populated,
            "denominator_status_distribution": denominator_status_distribution,
        },
        "safety_caps": safety_caps,
        "calculated_at": utc_now(),
    }
    return payload


def run_monthly_sync_pipeline(
    date_from: str | None,
    date_to: str | None,
    max_order_pages: int = 25,
    max_return_pages: int = 25,
    page_size: int = 20,
    max_join_lookups: int = 100,
    allow_large_sync: bool = False,
) -> dict[str, Any]:
    if not allow_large_sync and (
        max_order_pages > 50 or max_return_pages > 50 or max_join_lookups > 500
    ):
        message = "Large sync requires --allow-large-sync."
        return {
            "status": "ERROR",
            "date_from": date_from or "",
            "date_to": date_to or "",
            "order_rows": 0,
            "return_rows": 0,
            "customer_return_rows": 0,
            "courier_return_rows": 0,
            "joined_return_rows": 0,
            "summary_rows": 0,
            "customer_return_rate_populated_count": 0,
            "courier_return_rate_populated_count": 0,
            "ready_denominator_summary_rows": 0,
            "partial_denominator_summary_rows": 0,
            "missing_denominator_summary_rows": 0,
            "missing_denominator_rows": 0,
            "denominator_status_distribution": {},
            "denominator_metrics": {
                "summary_rows": 0,
                "ready_denominator_summary_rows": 0,
                "partial_denominator_summary_rows": 0,
                "missing_denominator_summary_rows": 0,
                "customer_return_rate_populated_count": 0,
                "courier_return_rate_populated_count": 0,
                "denominator_status_distribution": {},
            },
            "warnings": [message],
            "message": message,
            "output_paths": {},
            "pagination_diagnostics": {},
            "join_diagnostics": {},
            "join_cache": {},
            "order_pagination_stop_reason": "",
            "customer_return_pagination_stop_reason": "",
            "courier_return_pagination_stop_reason": "",
            "order_last_http_status": None,
            "customer_return_last_http_status": None,
            "courier_return_last_http_status": None,
            "order_last_safe_error": "",
            "customer_return_last_safe_error": "",
            "courier_return_last_safe_error": "",
            "return_cap_reached_any": False,
            "distinct_order_item_join_required": 0,
            "distinct_order_item_join_completed": 0,
            "completeness_status": "PARTIAL_UNKNOWN",
            "safety_caps": {
                "max_order_pages": max_order_pages,
                "max_return_pages": max_return_pages,
                "page_size": page_size,
                "max_join_lookups": max_join_lookups,
                "allow_large_sync": allow_large_sync,
            },
        }

    config = load_config()
    order_rows, order_diag, order_warnings = _extract_order_search_rows(date_from, date_to, max_pages=max_order_pages, page_size=page_size)
    customer_rows, customer_diag, customer_warnings = _extract_return_rows("customer_return", date_from, date_to, max_pages=max_return_pages, page_size=page_size)
    courier_rows, courier_diag, courier_warnings = _extract_return_rows("courier_return", date_from, date_to, max_pages=max_return_pages, page_size=page_size)

    orders_df = pd.DataFrame(order_rows, columns=ORDER_DETAIL_COLUMNS)
    if orders_df.empty:
        orders_df = pd.DataFrame(columns=ORDER_DETAIL_COLUMNS)
    else:
        orders_df = orders_df[ORDER_DETAIL_COLUMNS].copy()

    return_rows = customer_rows + courier_rows
    returns_df = pd.DataFrame(return_rows, columns=RETURN_DETAIL_COLUMNS)
    if returns_df.empty:
        returns_df = pd.DataFrame(columns=RETURN_DETAIL_COLUMNS)
    else:
        for column in RETURN_DETAIL_COLUMNS:
            if column not in returns_df.columns:
                returns_df[column] = ""
        returns_df = returns_df[RETURN_DETAIL_COLUMNS].copy()

    joined_returns_df, join_diagnostics = join_returns_to_orders(orders_df, returns_df, max_join_lookups=max_join_lookups)
    sales_cohort_detail_df = _sales_cohort_detail_frame(orders_df, joined_returns_df)
    summary_frames = build_monthly_summary_frames(orders_df, joined_returns_df, date_from, date_to)
    return_event_summary_df = summary_frames["return_event_summary"]
    sales_cohort_summary_df = summary_frames["sales_cohort_summary"]
    summary_df = summary_frames["combined_summary"]
    join_cache_frame = _read_join_cache_frame()

    orders_path = config.output_dir / MONTHLY_ORDERS_DETAIL_FILENAME
    returns_path = config.output_dir / MONTHLY_RETURNS_DETAIL_FILENAME
    return_event_detail_path = config.output_dir / RETURN_EVENT_DETAIL_FILENAME
    return_event_summary_path = config.output_dir / RETURN_EVENT_SUMMARY_FILENAME
    sales_cohort_orders_path = config.output_dir / SALES_COHORT_ORDER_DETAIL_FILENAME
    sales_cohort_summary_path = config.output_dir / SALES_COHORT_SUMMARY_FILENAME
    summary_path = config.output_dir / MONTHLY_SUMMARY_FILENAME
    summary_json_path = config.output_dir / MONTHLY_SUMMARY_JSON_FILENAME
    run_summary_path = config.output_dir / MONTHLY_RUN_SUMMARY_JSON_FILENAME

    _write_csv(orders_df.to_dict("records"), orders_path, ORDER_DETAIL_COLUMNS)
    _write_csv(returns_df.to_dict("records"), returns_path, RETURN_DETAIL_COLUMNS)
    _write_csv(joined_returns_df.to_dict("records"), return_event_detail_path, RETURN_DETAIL_COLUMNS)
    _write_csv(return_event_summary_df.to_dict("records"), return_event_summary_path, RETURN_EVENT_SUMMARY_COLUMNS)
    _write_csv(
        sales_cohort_detail_df.to_dict("records"),
        sales_cohort_orders_path,
        list(ORDER_DETAIL_COLUMNS) + ["customer_return_count", "courier_return_count", "total_return_count", "return_join_status"],
    )
    _write_csv(sales_cohort_summary_df.to_dict("records"), sales_cohort_summary_path, SALES_COHORT_SUMMARY_COLUMNS)
    _write_csv(summary_df.to_dict("records"), summary_path, SUMMARY_COLUMNS)

    return_event_rows = int(len(joined_returns_df.index))
    sales_cohort_order_rows = int(len(sales_cohort_detail_df.index))
    warnings: list[str] = []
    warnings.extend(order_warnings)
    warnings.extend(customer_warnings)
    warnings.extend(courier_warnings)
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

    customer_return_rows = int(returns_df["return_source"].fillna("").astype(str).eq("customer_return").sum()) if not returns_df.empty and "return_source" in returns_df.columns else 0
    courier_return_rows = int(returns_df["return_source"].fillna("").astype(str).eq("courier_return").sum()) if not returns_df.empty and "return_source" in returns_df.columns else 0
    pagination_diagnostics = {}
    pagination_diagnostics.update(_source_pagination_diagnostics("order", order_diag))
    pagination_diagnostics.update(_source_pagination_diagnostics("customer_return", customer_diag))
    pagination_diagnostics.update(_source_pagination_diagnostics("courier_return", courier_diag))
    pagination_diagnostics["return_cap_reached_any"] = _return_cap_reached_any({
        "customer_return_cap_reached": customer_diag.get("cap_reached", False),
        "courier_return_cap_reached": courier_diag.get("cap_reached", False),
    })
    join_diagnostics = {
        "return_rows_needing_join": join_diagnostics.get("return_rows_needing_join", 0),
        "distinct_return_order_item_ids": join_diagnostics.get("distinct_return_order_item_ids", 0),
        "order_item_ids_already_in_orders": join_diagnostics.get("order_item_ids_already_in_orders", 0),
        "order_item_ids_from_cache": join_diagnostics.get("order_item_ids_from_cache", 0),
        "distinct_order_item_join_required": join_diagnostics.get("distinct_order_item_join_required", 0),
        "distinct_order_item_join_completed": join_diagnostics.get("distinct_order_item_join_completed", 0),
        "join_cache_hit_count": join_diagnostics.get("join_cache_hit_count", 0),
        "live_join_lookups_attempted": join_diagnostics.get("live_join_lookups_attempted", 0),
        "live_join_success_count": join_diagnostics.get("live_join_success_count", 0),
        "live_join_missing_count": join_diagnostics.get("live_join_missing_count", 0),
        "join_lookups_attempted": join_diagnostics.get("join_lookups_attempted", 0),
        "join_success_count": join_diagnostics.get("join_success_count", 0),
        "join_missing_count": join_diagnostics.get("join_missing_count", 0),
        "join_cap_reached": bool(join_diagnostics.get("join_cap_reached", False)),
        "max_join_lookups": join_diagnostics.get("max_join_lookups", max_join_lookups),
    }
    completeness_status = _compute_completeness_status(pagination_diagnostics, join_diagnostics, warnings)
    safety_caps = {
        "max_order_pages": max_order_pages,
        "max_return_pages": max_return_pages,
        "page_size": page_size,
        "max_join_lookups": max_join_lookups,
        "allow_large_sync": allow_large_sync,
    }
    join_cache_payload = {
        "cache_rows": int(len(join_cache_frame.index)),
        "cache_hit_count": _safe_int(join_diagnostics.get("join_cache_hit_count")),
        "live_join_lookups_attempted": _safe_int(join_diagnostics.get("live_join_lookups_attempted")),
        "live_join_success_count": _safe_int(join_diagnostics.get("live_join_success_count")),
    }

    output_paths = {
        "monthly_orders_detail_csv": str(orders_path),
        "monthly_returns_detail_csv": str(returns_path),
        "return_event_detail_csv": str(return_event_detail_path),
        "return_event_summary_csv": str(return_event_summary_path),
        "sales_cohort_order_detail_csv": str(sales_cohort_orders_path),
        "sales_cohort_summary_csv": str(sales_cohort_summary_path),
        "monthly_summary_csv": str(summary_path),
        "monthly_summary_json": str(summary_json_path),
        "monthly_run_summary_json": str(run_summary_path),
    }

    summary_json_payload = {
        "status": "SUCCESS_WITH_WARNINGS" if warnings else "SUCCESS",
        "date_from": date_from or "",
        "date_to": date_to or "",
        "summary_rows": int(len(summary_df.index)),
        "generated_at": utc_now(),
        "output_paths": output_paths,
        "pagination_diagnostics": pagination_diagnostics,
        "join_diagnostics": join_diagnostics,
        "join_cache": join_cache_payload,
        "completeness_status": completeness_status,
        "safety_caps": safety_caps,
    }
    _write_json(summary_json_path, summary_json_payload)

    run_summary_payload = _summary_json_from_frames(
        return_event_summary_df,
        sales_cohort_summary_df,
        summary_df,
        date_from,
        date_to,
        return_event_rows=return_event_rows,
        sales_cohort_order_rows=sales_cohort_order_rows,
        return_rows=int(len(returns_df.index)),
        customer_return_rows=customer_return_rows,
        courier_return_rows=courier_return_rows,
        joined_rows=return_event_rows,
        warnings=warnings,
        output_paths=output_paths,
        pagination_diagnostics=pagination_diagnostics,
        join_diagnostics=join_diagnostics,
        completeness_status=completeness_status,
        safety_caps=safety_caps,
    )
    run_summary_payload["join_cache"] = join_cache_payload
    run_summary_payload["output_paths"] = output_paths
    _write_json(run_summary_path, run_summary_payload)

    return {
        **run_summary_payload,
        "status": "SUCCESS_WITH_WARNINGS" if warnings else "SUCCESS",
        "warnings": warnings,
        "completeness_status": completeness_status,
        "pagination_diagnostics": pagination_diagnostics,
        "join_diagnostics": join_diagnostics,
        "join_cache": join_cache_payload,
        "safety_caps": safety_caps,
        "semantic_warning": "Return Event View and Sales Cohort View answer different business questions.",
    }


def load_monthly_output_frames() -> dict[str, pd.DataFrame]:
    config = load_config()
    return {
        "orders": _read_csv_frame(config.output_dir / MONTHLY_ORDERS_DETAIL_FILENAME, ORDER_DETAIL_COLUMNS),
        "returns": _read_csv_frame(config.output_dir / MONTHLY_RETURNS_DETAIL_FILENAME, RETURN_DETAIL_COLUMNS),
        "return_event_detail": _read_csv_frame(config.output_dir / RETURN_EVENT_DETAIL_FILENAME, RETURN_DETAIL_COLUMNS),
        "return_event_summary": _read_csv_frame(config.output_dir / RETURN_EVENT_SUMMARY_FILENAME, RETURN_EVENT_SUMMARY_COLUMNS),
        "sales_cohort_orders": _read_csv_frame(
            config.output_dir / SALES_COHORT_ORDER_DETAIL_FILENAME,
            list(ORDER_DETAIL_COLUMNS) + ["customer_return_count", "courier_return_count", "total_return_count", "return_join_status"],
        ),
        "sales_cohort_summary": _read_csv_frame(config.output_dir / SALES_COHORT_SUMMARY_FILENAME, SALES_COHORT_SUMMARY_COLUMNS),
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
