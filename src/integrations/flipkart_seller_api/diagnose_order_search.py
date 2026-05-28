"""Read-only shipment/order search diagnostic for the isolated Flipkart API app."""

from __future__ import annotations

import argparse
import csv
import json
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Iterable

from .client import FlipkartApiClient
from .config import load_config
from .db import connect, upsert, utc_now


DIAGNOSTIC_JSON_FILENAME = "api_order_search_diagnostic.json"
DIAGNOSTIC_CSV_FILENAME = "api_order_search_diagnostic.csv"
DETAIL_OUTPUT_FILENAME = "api_order_denominator_detail.csv"
SUMMARY_OUTPUT_FILENAME = "api_order_denominator_summary.csv"
SUMMARY_JSON_FILENAME = "api_order_denominator_summary.json"
SKU_TARGETED_DIAGNOSTIC_JSON_FILENAME = "api_sku_targeted_denominator_diagnostic.json"
SKU_TARGETED_DIAGNOSTIC_CSV_FILENAME = "api_sku_targeted_denominator_diagnostic.csv"

DETAIL_COLUMNS = [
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
    "courier_return",
    "denominator_source",
    "denominator_target_sku",
    "quantity",
    "fetched_at",
]

SUMMARY_COLUMNS = [
    "fsn",
    "sku",
    "product_title",
    "order_item_count",
    "delivered_or_shipped_count",
    "cancelled_count",
    "courier_return_flag_count",
    "date_from",
    "date_to",
    "calculated_at",
]

DIAGNOSTIC_CSV_COLUMNS = [
    "variant_name",
    "endpoint",
    "http_status",
    "row_index",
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
    "source_kind",
    "range_label",
    "sku_mode",
    "fetched_at",
]


@dataclass(frozen=True)
class SearchVariant:
    name: str
    endpoint: str
    request_body: dict[str, Any]
    source_kind: str
    range_label: str
    sku_mode: str
    date_filter: str


SKU_TARGETED_MAX_SKUS = 20
SKU_TARGETED_MAX_REQUESTS = 10


def _safe_text(value: Any) -> str:
    if value in (None, ""):
        return ""
    return str(value).strip()


def _safe_number(value: Any) -> float | None:
    if value in (None, ""):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _safe_date_text(value: str | None) -> str | None:
    if not value:
        return None
    try:
        return date.fromisoformat(str(value)).isoformat()
    except ValueError:
        return str(value)


def _shift_date_text(value: str | None, days: int) -> str | None:
    if not value:
        return None
    try:
        return (date.fromisoformat(str(value)) + timedelta(days=days)).isoformat()
    except ValueError:
        return str(value)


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

    candidate_keys = ["shipments", "orders", "orderItems", "items", "content", "data", "result"]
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

    dict_values = [value for value in payload.values() if isinstance(value, dict)]
    for value in dict_values:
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


def _normalize_order_item(row: dict[str, Any]) -> dict[str, Any] | None:
    order_item_id = _safe_text(_pick(row, "orderItemId", "order_item_id"))
    if not order_item_id:
        return None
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
        "courier_return": _safe_text(_pick(row, "courierReturn", "courier_return")),
        "quantity": _safe_number(_pick(row, "quantity", "qty")),
        "selling_price": _safe_number(_pick(row, "sellingPrice", "selling_price", "salePrice", "itemPrice")),
        "fetched_at": utc_now(),
    }


def _safe_variant_body(filter_body: dict[str, Any], page_size: int, sort_field: str) -> dict[str, Any]:
    return {
        "filter": filter_body,
        "pagination": {"pageSize": page_size},
        "sort": {"field": sort_field, "order": "desc"},
    }


def _with_sku(filter_body: dict[str, Any], sku: str | None) -> dict[str, Any]:
    if not sku:
        return filter_body
    clone = dict(filter_body)
    clone["sku"] = [sku]
    return clone


def _shipment_variants(date_from: str | None, date_to: str | None, page_size: int, test_sku: str | None) -> list[SearchVariant]:
    base_ranges = [
        ("narrow", date_from, date_to),
    ]
    variants: list[SearchVariant] = []
    for range_label, start, end in base_ranges:
        order_date = {"from": start, "to": end}
        dispatch_after_date = {"from": start, "to": end}
        dispatch_by_date = {"from": start, "to": end}
        cancellation_date = {"from": start, "to": end}

        pre_dispatch_states = ["APPROVED", "PACKING_IN_PROGRESS", "PACKED", "FORM_FAILED", "READY_TO_DISPATCH"]
        post_dispatch_states = ["SHIPPED", "DELIVERED", "PICKUP_COMPLETE"]

        variant_filters = [
            ("shipments.preDispatch.orderDate", "preDispatch", _safe_variant_body(
                _with_sku({"type": "preDispatch", "states": pre_dispatch_states, "orderDate": order_date}, test_sku),
                page_size,
                "orderDate",
            ), "shipments", range_label, "with_sku" if test_sku else "no_sku", "orderDate"),
            ("shipments.postDispatch.dispatchAfterDate", "postDispatch", _safe_variant_body(
                _with_sku({"type": "postDispatch", "states": post_dispatch_states, "dispatchAfterDate": dispatch_after_date}, test_sku),
                page_size,
                "dispatchByDate",
            ), "shipments", range_label, "with_sku" if test_sku else "no_sku", "dispatchAfterDate"),
            ("shipments.cancelled.cancellationDate", "cancelled", _safe_variant_body(
                _with_sku(
                    {
                        "type": "cancelled",
                        "cancellationType": "MarketPlace Cancellation",
                        "cancellationDate": cancellation_date,
                    },
                    test_sku,
                ),
                page_size,
                "dispatchByDate",
            ), "shipments", range_label, "with_sku" if test_sku else "no_sku", "cancellationDate"),
            ("shipments.noType.orderDate", "none", _safe_variant_body(
                _with_sku({"orderDate": order_date}, test_sku),
                page_size,
                "orderDate",
            ), "shipments", range_label, "with_sku" if test_sku else "no_sku", "orderDate"),
        ]

        for name, _, request_body, source_kind, label, sku_mode, date_filter in variant_filters:
            variants.append(
                SearchVariant(
                    name=name if not test_sku else f"{name}.{sku_mode}",
                    endpoint="/sellers/v3/shipments/filter/",
                    request_body=request_body,
                    source_kind=source_kind,
                    range_label=label,
                    sku_mode=sku_mode,
                    date_filter=date_filter,
                )
            )
    return variants


def _order_variants(date_from: str | None, date_to: str | None, page_size: int, test_sku: str | None) -> list[SearchVariant]:
    base_ranges = [
        ("narrow", date_from, date_to),
    ]
    variants: list[SearchVariant] = []
    for range_label, start, end in base_ranges:
        order_date = {"fromDate": start, "toDate": end}
        dispatch_after_date = {"fromDate": start, "toDate": end}
        dispatch_by_date = {"fromDate": start, "toDate": end}
        modified_date = {"fromDate": start, "toDate": end}

        variant_filters = [
            ("orders.orderDate", _safe_variant_body(_with_sku({"orderDate": order_date}, test_sku), page_size, "orderDate"), "orders", range_label, "with_sku" if test_sku else "no_sku", "orderDate"),
            ("orders.dispatchAfterDate", _safe_variant_body(_with_sku({"dispatchAfterDate": dispatch_after_date}, test_sku), page_size, "dispatchByDate"), "orders", range_label, "with_sku" if test_sku else "no_sku", "dispatchAfterDate"),
            ("orders.dispatchByDate", _safe_variant_body(_with_sku({"dispatchByDate": dispatch_by_date}, test_sku), page_size, "dispatchByDate"), "orders", range_label, "with_sku" if test_sku else "no_sku", "dispatchByDate"),
            ("orders.modifiedDate", _safe_variant_body(_with_sku({"modifiedDate": modified_date}, test_sku), page_size, "dispatchByDate"), "orders", range_label, "with_sku" if test_sku else "no_sku", "modifiedDate"),
        ]
        for name, request_body, source_kind, label, sku_mode, date_filter in variant_filters:
            variants.append(
                SearchVariant(
                    name=name if not test_sku else f"{name}.{sku_mode}",
                    endpoint="/sellers/v2/orders/search",
                    request_body=request_body,
                    source_kind=source_kind,
                    range_label=label,
                    sku_mode=sku_mode,
                    date_filter=date_filter,
                )
            )
    return variants


def _build_variants(
    date_from: str | None,
    date_to: str | None,
    page_size: int,
    max_variants: int,
    test_sku: str | None,
    wider_date_from: str | None,
    wider_date_to: str | None,
) -> list[SearchVariant]:
    safe_max = max(1, max_variants)
    variants = _shipment_variants(date_from, date_to, page_size, None) + _order_variants(date_from, date_to, page_size, None)
    if test_sku:
        variants = (
            _shipment_variants(date_from, date_to, page_size, None)
            + _shipment_variants(date_from, date_to, page_size, test_sku)
            + _order_variants(date_from, date_to, page_size, None)
            + _order_variants(date_from, date_to, page_size, test_sku)
        )
    if wider_date_from and wider_date_to:
        variants.extend(_shipment_variants(wider_date_from, wider_date_to, page_size, None))
        variants.extend(_order_variants(wider_date_from, wider_date_to, page_size, None))
        if test_sku:
            variants.extend(_shipment_variants(wider_date_from, wider_date_to, page_size, test_sku))
            variants.extend(_order_variants(wider_date_from, wider_date_to, page_size, test_sku))
    return variants[:safe_max]


def _extract_safe_rows(variant: SearchVariant, payload: Any, http_status: int | None) -> list[dict[str, Any]]:
    safe_rows: list[dict[str, Any]] = []
    for row in _flatten_order_item_records(payload):
        normalized = _normalize_order_item(row)
        if not normalized:
            continue
        safe_rows.append(
            {
                "variant_name": variant.name,
                "endpoint": variant.endpoint,
                "http_status": http_status,
                "row_index": len(safe_rows) + 1,
                "order_item_id": normalized["order_item_id"],
                "order_id": normalized["order_id"],
                "shipment_id": normalized["shipment_id"],
                "sku": normalized["sku"],
                "fsn": normalized["fsn"],
                "listing_id": normalized["listing_id"],
                "product_title": normalized["product_title"],
                "order_date": normalized["order_date"],
                "order_status": normalized["order_status"],
                "shipment_status": normalized["shipment_status"],
                "source_kind": variant.source_kind,
                "range_label": variant.range_label,
                "sku_mode": variant.sku_mode,
                "fetched_at": normalized["fetched_at"],
            }
        )
    return safe_rows


def _extract_variant_rows(payload: Any) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for row in _flatten_order_item_records(payload):
        normalized = _normalize_order_item(row)
        if normalized:
            rows.append(normalized)
    return rows


def _request_variant(client: FlipkartApiClient, variant: SearchVariant) -> dict[str, Any]:
    return client.post(variant.endpoint, json_body=variant.request_body)


def _variant_summary(variant: SearchVariant, result: dict[str, Any]) -> dict[str, Any]:
    rows = _extract_variant_rows(result.get("data"))
    extracted_rows = [row for row in rows if _safe_text(row.get("order_item_id"))]
    return {
        "name": variant.name,
        "endpoint": variant.endpoint,
        "params_safe": variant.request_body,
        "http_status": result.get("http_status"),
        "rows_seen": len(rows),
        "order_item_rows_extracted": len(extracted_rows),
        "sku_found_count": sum(1 for row in extracted_rows if _safe_text(row.get("sku"))),
        "fsn_found_count": sum(1 for row in extracted_rows if _safe_text(row.get("fsn"))),
        "status": "SUCCESS"
        if result.get("http_status") == 200 and extracted_rows
        else "SUCCESS_NO_ROWS"
        if result.get("http_status") == 200
        else "ERROR",
        "safe_error": "" if result.get("http_status") == 200 and extracted_rows else _safe_text(result.get("message")),
    }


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


def _load_json(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None
    return payload if isinstance(payload, dict) else None


def _best_variant_from_summaries(summaries: list[dict[str, Any]]) -> dict[str, Any] | None:
    successful = [summary for summary in summaries if _safe_int(summary.get("order_item_rows_extracted")) > 0 and summary.get("http_status") == 200]
    if not successful:
        return None
    successful.sort(
        key=lambda summary: (
            _safe_int(summary.get("order_item_rows_extracted")),
            _safe_int(summary.get("rows_seen")),
            1 if summary.get("http_status") == 200 else 0,
        ),
        reverse=True,
    )
    return successful[0]


def _safe_int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def run_order_search_diagnostic(
    date_from: str | None,
    date_to: str | None,
    page_size: int = 5,
    max_variants: int = 20,
    test_sku: str | None = None,
    wider_date_from: str | None = None,
    wider_date_to: str | None = None,
) -> dict[str, Any]:
    client = FlipkartApiClient()
    safe_page_size = max(1, min(20, page_size))
    variants = _build_variants(date_from, date_to, safe_page_size, max_variants, test_sku, wider_date_from, wider_date_to)
    all_variant_summaries: list[dict[str, Any]] = []
    safe_rows: list[dict[str, Any]] = []

    for variant in variants:
        result = _request_variant(client, variant)
        summary = _variant_summary(variant, result)
        all_variant_summaries.append(summary)
        safe_rows.extend(_extract_safe_rows(variant, result.get("data"), result.get("http_status")))

    best_variant = _best_variant_from_summaries(all_variant_summaries)
    successful_variants = sum(1 for row in all_variant_summaries if _safe_int(row.get("order_item_rows_extracted")) > 0 and row.get("http_status") == 200)
    warnings: list[str] = []
    if not best_variant:
        warnings.append("No working shipment/order search variant found.")

    status = "SUCCESS" if best_variant and not warnings else "SUCCESS_WITH_WARNINGS" if best_variant or any(row.get("http_status") == 200 for row in all_variant_summaries) else "ERROR"
    if not any(row.get("http_status") == 200 for row in all_variant_summaries):
        status = "ERROR"

    config = load_config()
    csv_path = _write_csv(safe_rows, config.output_dir / DIAGNOSTIC_CSV_FILENAME, DIAGNOSTIC_CSV_COLUMNS)
    json_path = _write_json(
        config.output_dir / DIAGNOSTIC_JSON_FILENAME,
        {
            "status": status,
            "date_from": date_from or "",
            "date_to": date_to or "",
            "variants_tested": len(all_variant_summaries),
            "successful_variants": successful_variants,
            "best_variant": best_variant or {},
            "all_variants": all_variant_summaries,
            "output_paths": {
                "diagnostic_json": str(config.output_dir / DIAGNOSTIC_JSON_FILENAME),
                "diagnostic_csv": str(csv_path),
            },
            "warnings": warnings,
        },
    )
    return {
        "status": status,
        "date_from": date_from or "",
        "date_to": date_to or "",
        "variants_tested": len(all_variant_summaries),
        "successful_variants": successful_variants,
        "best_variant": best_variant or {},
        "all_variants": all_variant_summaries,
        "output_paths": {
            "diagnostic_json": str(json_path),
            "diagnostic_csv": str(csv_path),
        },
        "warnings": warnings,
    }


def _normalize_diagnostic_summary(report: dict[str, Any] | None) -> dict[str, Any] | None:
    if not report:
        return None
    best_variant = report.get("best_variant") or {}
    return {
        "status": report.get("status") or "",
        "date_from": report.get("date_from") or "",
        "date_to": report.get("date_to") or "",
        "variants_tested": _safe_int(report.get("variants_tested")),
        "successful_variants": _safe_int(report.get("successful_variants")),
        "best_variant_found": bool(best_variant.get("name")),
        "best_variant": best_variant,
        "output_paths": report.get("output_paths") or {},
        "warnings": report.get("warnings") or [],
    }


def load_saved_order_search_diagnostic() -> dict[str, Any] | None:
    report = _load_json(load_config().output_dir / DIAGNOSTIC_JSON_FILENAME)
    return _normalize_diagnostic_summary(report)


def _load_search_variant_for_denominator(
    date_from: str | None,
    date_to: str | None,
    shipment_search_mode: str = "auto",
    shipment_type: str | None = None,
    date_filter: str | None = None,
) -> dict[str, Any] | None:
    if shipment_search_mode == "shipments" or shipment_type or date_filter:
        filter_name = date_filter or "orderDate"
        if filter_name == "cancellationDate":
            body = _safe_variant_body(
                {
                    "type": shipment_type or "cancelled",
                    "cancellationType": "MarketPlace Cancellation",
                    "cancellationDate": {"from": date_from, "to": date_to},
                },
                20,
                "dispatchByDate",
            )
            return {
                "name": f"manual.shipments.{shipment_type or 'cancelled'}.{filter_name}",
                "endpoint": "/sellers/v3/shipments/filter/",
                "params_safe": body,
            }
        body = _safe_variant_body(
            {
                "type": shipment_type or "preDispatch",
                "states": ["APPROVED", "PACKING_IN_PROGRESS", "PACKED", "FORM_FAILED", "READY_TO_DISPATCH"],
                filter_name: {"from": date_from, "to": date_to},
            },
            20,
            "orderDate" if filter_name == "orderDate" else "dispatchByDate",
        )
        return {
            "name": f"manual.shipments.{shipment_type or 'preDispatch'}.{filter_name}",
            "endpoint": "/sellers/v3/shipments/filter/",
            "params_safe": body,
        }

    if shipment_search_mode != "auto":
        return None
    diagnostic = load_saved_order_search_diagnostic()
    if not diagnostic:
        return None
    best_variant = diagnostic.get("best_variant") or {}
    if not best_variant.get("name") or _safe_int(best_variant.get("order_item_rows_extracted")) <= 0:
        return None
    return {
        "name": _safe_text(best_variant.get("name")),
        "endpoint": _safe_text(best_variant.get("endpoint")),
        "params_safe": best_variant.get("params_safe") or {},
    }


def _resolve_order_date_window(date_from: str | None, date_to: str | None, mode: str, lookback_days: int) -> tuple[str | None, str | None]:
    if mode == "wider":
        return _shift_date_text(date_from, -max(0, lookback_days)), _safe_date_text(date_to)
    return _safe_date_text(date_from), _safe_date_text(date_to)


def _resolve_output_path(value: str | None) -> Path | None:
    if not value:
        return None
    candidate = Path(value)
    if candidate.exists():
        return candidate
    config = load_config()
    fallback = config.output_dir / value
    return fallback if fallback.exists() else candidate


def _load_unique_skus_from_csv(path: Path) -> list[str]:
    if not path.exists():
        return []
    try:
        with path.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            if reader.fieldnames:
                fieldnames = list(reader.fieldnames)
                sku_field = next((name for name in fieldnames if name and name.lower() == "sku"), fieldnames[0])
                seen: set[str] = set()
                skus: list[str] = []
                for row in reader:
                    value = _safe_text(row.get(sku_field))
                    if not value or value in seen:
                        continue
                    seen.add(value)
                    skus.append(value)
                return skus
    except Exception:
        return []
    return []


def _load_target_skus(test_sku: str | None, sku_list_csv: str | None, max_skus: int | None = None) -> list[str]:
    if test_sku:
        return [_safe_text(test_sku)]
    sku_path = _resolve_output_path(sku_list_csv) if sku_list_csv else load_config().output_dir / "api_return_intelligence_summary.csv"
    skus = _load_unique_skus_from_csv(sku_path) if sku_path else []
    cap = max(1, min(SKU_TARGETED_MAX_SKUS, int(max_skus or SKU_TARGETED_MAX_SKUS)))
    return skus[:cap]


def _build_order_date_variant(
    date_from: str | None,
    date_to: str | None,
    page_size: int,
    sku: str | None = None,
    mode_label: str = "standard",
) -> SearchVariant:
    filter_body: dict[str, Any] = {"orderDate": {"fromDate": date_from, "toDate": date_to}}
    if sku:
        filter_body["sku"] = [sku]
    request_body = _safe_variant_body(filter_body, page_size, "orderDate")
    sku_mode = "with_sku" if sku else "no_sku"
    suffix = f".{sku_mode}" if sku else ""
    return SearchVariant(
        name=f"orders.orderDate.{mode_label}{suffix}",
        endpoint="/sellers/v2/orders/search",
        request_body=request_body,
        source_kind="orders",
        range_label=mode_label,
        sku_mode=sku_mode,
        date_filter="orderDate",
    )


def _dedupe_rows_by_order_item_id(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen: set[str] = set()
    deduped: list[dict[str, Any]] = []
    for row in rows:
        order_item_id = _safe_text(row.get("order_item_id"))
        if not order_item_id or order_item_id in seen:
            continue
        seen.add(order_item_id)
        deduped.append(row)
    return deduped


def _row_identity_key(row: dict[str, Any]) -> tuple[str, str, str, str]:
    order_item_id = _safe_text(row.get("order_item_id"))
    if order_item_id:
        return (order_item_id, "", "", "")
    return (
        "",
        _safe_text(row.get("sku")),
        _safe_text(row.get("fsn")),
        "|".join(
            value
            for value in (
                _safe_text(row.get("order_id")),
                _safe_text(row.get("shipment_id")),
            )
            if value
        ),
    )


def _dedupe_rows_with_fallback(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen_order_item_ids: set[str] = set()
    seen_fallback: set[tuple[str, str, str, str]] = set()
    deduped: list[dict[str, Any]] = []
    for row in rows:
        order_item_id = _safe_text(row.get("order_item_id"))
        if order_item_id:
            if order_item_id in seen_order_item_ids:
                continue
            seen_order_item_ids.add(order_item_id)
            deduped.append(row)
            continue
        fallback_key = _row_identity_key(row)
        if fallback_key in seen_fallback:
            continue
        seen_fallback.add(fallback_key)
        deduped.append(row)
    return deduped


def _normalize_denominator_row(row: dict[str, Any]) -> dict[str, Any] | None:
    order_item_id = _safe_text(_pick(row, "orderItemId", "order_item_id"))
    if not order_item_id:
        return None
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
        "courier_return": _safe_text(_pick(row, "courierReturn", "courier_return")),
        "denominator_source": _safe_text(_pick(row, "denominator_source")),
        "denominator_target_sku": _safe_text(_pick(row, "denominator_target_sku")),
        "quantity": _safe_number(_pick(row, "quantity", "qty")),
        "selling_price": _safe_number(_pick(row, "sellingPrice", "selling_price", "salePrice", "itemPrice")),
        "fetched_at": utc_now(),
    }


def _cache_denominator_row(row: dict[str, Any]) -> None:
    upsert(
        "api_order_items",
        {
            "order_item_id": row.get("order_item_id"),
            "order_id": row.get("order_id"),
            "shipment_id": row.get("shipment_id"),
            "fsn": row.get("fsn"),
            "sku": row.get("sku"),
            "listing_id": row.get("listing_id"),
            "product_title": row.get("product_title"),
            "quantity": row.get("quantity"),
            "selling_price": row.get("selling_price"),
            "total_price": None,
            "shipping_charge": None,
            "customer_price": None,
            "flipkart_discount": None,
            "order_status": row.get("order_status"),
            "shipment_status": row.get("shipment_status"),
            "courier_return": row.get("courier_return"),
            "order_date": row.get("order_date"),
            "updated_at": None,
            "location_id": None,
            "fetched_at": row.get("fetched_at"),
            "raw_json_hash": None,
        },
        ["order_item_id"],
    )


def _extract_rows_from_response(payload: Any, denominator_source: str = "", denominator_target_sku: str = "") -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for row in _flatten_order_item_records(payload):
        normalized = _normalize_denominator_row(row)
        if normalized:
            normalized["denominator_source"] = denominator_source
            normalized["denominator_target_sku"] = denominator_target_sku
            rows.append(normalized)
    return rows


def _fetch_variant_pages(
    client: FlipkartApiClient,
    variant: dict[str, Any],
    max_pages: int,
    page_size: int,
) -> dict[str, Any]:
    endpoint = _safe_text(variant.get("endpoint"))
    request_body = variant.get("params_safe") or {}
    filter_body = request_body.get("filter") if isinstance(request_body, dict) else {}
    sku_values = filter_body.get("sku") if isinstance(filter_body, dict) else None
    denominator_target_sku = _safe_text(sku_values[0]) if isinstance(sku_values, list) and sku_values else ""
    denominator_source = _safe_text(variant.get("range_label")) or "standard"
    seen_order_item_ids: set[str] = set()
    rows: list[dict[str, Any]] = []
    warnings: list[str] = []
    next_url: str | None = None
    current_body = dict(request_body)

    for page_number in range(1, max(1, max_pages) + 1):
        if page_number == 1:
            result = client.post(endpoint, json_body=current_body)
        else:
            if not next_url:
                break
            result = client.get(next_url)

        page_rows = _extract_rows_from_response(result.get("data"), denominator_source=denominator_source, denominator_target_sku=denominator_target_sku)
        if not page_rows:
            if result.get("status") != "READY":
                warnings.append("Live shipment/order search was unavailable for denominator sync.")
            break

        for row in page_rows:
            order_item_id = _safe_text(row.get("order_item_id"))
            if not order_item_id or order_item_id in seen_order_item_ids:
                continue
            seen_order_item_ids.add(order_item_id)
            rows.append(row)
            _cache_denominator_row(row)

        payload = result.get("data") if isinstance(result.get("data"), dict) else {}
        next_url = _safe_text(payload.get("nextPageUrl") or payload.get("nextPageURL"))
        if not next_url:
            break
        if page_number >= max_pages:
            break

    return {
        "status": "SUCCESS_WITH_WARNINGS" if warnings else "SUCCESS",
        "rows": rows,
        "warnings": warnings,
        "variant": variant,
        "page_size": page_size,
    }


def _load_cached_order_items(date_from: str | None, date_to: str | None) -> list[dict[str, Any]]:
    where = []
    params: list[Any] = []
    if date_from:
        where.append("date(order_date) >= date(?)")
        params.append(date_from)
    if date_to:
        where.append("date(order_date) <= date(?)")
        params.append(date_to)
    sql = "SELECT order_item_id, order_id, shipment_id, sku, fsn, listing_id, product_title, order_date, order_status, shipment_status, courier_return, quantity, selling_price, fetched_at FROM api_order_items"
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY order_date ASC"
    with connect() as conn:
        rows = [dict(row) for row in conn.execute(sql, params).fetchall()]
    return rows


def _is_delivered_or_shipped(row: dict[str, Any]) -> bool:
    status_text = " ".join(
        _safe_text(row.get(key)).lower()
        for key in ("order_status", "shipment_status")
        if _safe_text(row.get(key))
    )
    return any(token in status_text for token in ("delivered", "shipped", "dispatched", "in_transit", "in transit", "packed"))


def _is_cancelled(row: dict[str, Any]) -> bool:
    status_text = " ".join(
        _safe_text(row.get(key)).lower()
        for key in ("order_status", "shipment_status")
        if _safe_text(row.get(key))
    )
    return "cancel" in status_text


def _has_courier_return(row: dict[str, Any]) -> bool:
    value = _safe_text(row.get("courier_return")).lower()
    return value not in {"", "false", "0", "no", "none", "null"}


def fetch_order_items_for_denominator(
    date_from: str | None,
    date_to: str | None,
    max_pages: int = 3,
    page_size: int = 20,
    shipment_search_mode: str = "auto",
    shipment_type: str | None = None,
    date_filter: str | None = None,
    mode: str = "standard",
    lookback_days: int = 0,
    max_skus: int = SKU_TARGETED_MAX_SKUS,
    test_sku: str | None = None,
    sku_list_csv: str | None = None,
) -> dict[str, Any]:
    safe_page_size = max(1, min(20, page_size))
    safe_max_pages = max(1, min(10, max_pages))
    effective_date_from, effective_date_to = _resolve_order_date_window(date_from, date_to, mode, lookback_days)
    client = FlipkartApiClient()
    all_rows: list[dict[str, Any]] = []
    warnings: list[str] = []
    search_variants: list[dict[str, Any]] = []
    sku_results: list[dict[str, Any]] = []
    target_sku_count = 0

    if mode == "sku-targeted":
        target_skus = _load_target_skus(test_sku, sku_list_csv, max_skus=max_skus)
        target_sku_count = len(target_skus)
        if not target_skus:
            warnings.append("No target SKUs were available for sku-targeted denominator sync.")
        request_cap = max(1, min(SKU_TARGETED_MAX_REQUESTS, safe_max_pages * max(1, len(target_skus))))
        pages_per_sku = max(1, min(safe_max_pages, max(1, request_cap // max(1, len(target_skus)))))
        for sku in target_skus:
            variant = _build_order_date_variant(effective_date_from, effective_date_to, safe_page_size, sku=sku, mode_label=mode)
            payload = _fetch_variant_pages(client, variant.__dict__, max_pages=pages_per_sku, page_size=safe_page_size)
            search_variants.append(variant.__dict__)
            all_rows.extend(payload.get("rows") or [])
            warnings.extend(payload.get("warnings") or [])
            sku_results.append(
                {
                    "sku": sku,
                    "status": payload.get("status") or "ERROR",
                    "rows_seen": len(payload.get("rows") or []),
                    "warnings": payload.get("warnings") or [],
                }
            )
            if len(search_variants) * pages_per_sku >= request_cap:
                break
    else:
        variant = _build_order_date_variant(effective_date_from, effective_date_to, safe_page_size, mode_label=mode)
        payload = _fetch_variant_pages(client, variant.__dict__, max_pages=safe_max_pages, page_size=safe_page_size)
        search_variants.append(variant.__dict__)
        all_rows.extend(payload.get("rows") or [])
        warnings.extend(payload.get("warnings") or [])

    rows = _dedupe_rows_with_fallback(all_rows)
    if not rows:
        warnings.append("No working orders.orderDate denominator rows were returned.")

    return {
        "status": "SUCCESS_WITH_WARNINGS" if warnings else "SUCCESS",
        "date_from": _safe_date_text(date_from) or "",
        "date_to": _safe_date_text(date_to) or "",
        "effective_date_from": effective_date_from or "",
        "effective_date_to": effective_date_to or "",
        "rows": rows,
        "rows_seen": len(rows),
        "search_variant": search_variants[0] if search_variants else None,
        "search_variants": search_variants,
        "sku_results": sku_results,
        "mode": mode,
        "lookback_days": max(0, int(lookback_days or 0)),
        "target_sku_count": target_sku_count,
        "warnings": warnings,
        "fetched_at": utc_now(),
    }


def _overlap_metrics(return_rows: list[dict[str, Any]], denominator_rows: list[dict[str, Any]]) -> dict[str, int]:
    return_skus = {value for value in (_safe_text(row.get("sku")) for row in return_rows) if value}
    denominator_skus = {value for value in (_safe_text(row.get("sku")) for row in denominator_rows) if value}
    return_fsns = {value for value in (_safe_text(row.get("fsn")) for row in return_rows) if value}
    denominator_fsns = {value for value in (_safe_text(row.get("fsn")) for row in denominator_rows) if value}
    return {
        "return_sku_count": len(return_skus),
        "denominator_sku_count": len(denominator_skus),
        "return_fsn_count": len(return_fsns),
        "denominator_fsn_count": len(denominator_fsns),
        "overlap_sku_count": len(return_skus & denominator_skus),
        "overlap_fsn_count": len(return_fsns & denominator_fsns),
    }


def _write_sku_targeted_diagnostic(
    return_summary_rows: list[dict[str, Any]],
    denominator_rows_before: list[dict[str, Any]],
    denominator_rows_after: list[dict[str, Any]],
    target_sku_count: int,
    sku_results: list[dict[str, Any]],
    warnings: list[str],
    order_item_rows_added: int,
) -> dict[str, Any]:
    config = load_config()
    before_metrics = _overlap_metrics(return_summary_rows, denominator_rows_before) if return_summary_rows else {}
    after_metrics = _overlap_metrics(return_summary_rows, denominator_rows_after) if return_summary_rows else {}
    sku_success_count = sum(1 for row in sku_results if _safe_int(row.get("rows_seen")) > 0 and _safe_text(row.get("status")) in {"SUCCESS", "SUCCESS_WITH_WARNINGS"})
    sku_no_rows_count = sum(1 for row in sku_results if _safe_int(row.get("rows_seen")) == 0 and _safe_text(row.get("status")) in {"SUCCESS", "SUCCESS_WITH_WARNINGS"})
    sku_error_count = sum(1 for row in sku_results if _safe_text(row.get("status")) == "ERROR")
    payload = {
        "status": "SUCCESS_WITH_WARNINGS" if warnings else "SUCCESS",
        "sku_count_requested": target_sku_count,
        "sku_count_tested": len(sku_results),
        "sku_success_count": sku_success_count,
        "sku_no_rows_count": sku_no_rows_count,
        "sku_error_count": sku_error_count,
        "order_item_rows_added": order_item_rows_added,
        "unique_order_item_rows_after_dedupe": len(denominator_rows_after),
        "overlap_before": before_metrics.get("overlap_sku_count", 0) if return_summary_rows else 0,
        "overlap_after": after_metrics.get("overlap_sku_count", 0) if return_summary_rows else 0,
        "warnings": warnings,
        "calculated_at": utc_now(),
    }
    json_path = _write_json(config.output_dir / SKU_TARGETED_DIAGNOSTIC_JSON_FILENAME, payload)
    _write_csv([payload], config.output_dir / SKU_TARGETED_DIAGNOSTIC_CSV_FILENAME, list(payload))
    payload["output_paths"] = {
        "diagnostic_json": str(json_path),
        "diagnostic_csv": str(config.output_dir / SKU_TARGETED_DIAGNOSTIC_CSV_FILENAME),
    }
    return payload


def build_order_denominator_summary(
    date_from: str | None,
    date_to: str | None,
    max_pages: int = 3,
    page_size: int = 20,
    shipment_search_mode: str = "auto",
    shipment_type: str | None = None,
    date_filter: str | None = None,
    mode: str = "standard",
    lookback_days: int = 0,
    max_skus: int = SKU_TARGETED_MAX_SKUS,
    test_sku: str | None = None,
    sku_list_csv: str | None = None,
) -> dict[str, Any]:
    config = load_config()
    return_summary_path = config.output_dir / "api_return_intelligence_summary.csv"
    return_summary_rows: list[dict[str, Any]] = []
    if return_summary_path.exists():
        with return_summary_path.open("r", encoding="utf-8", newline="") as handle:
            return_summary_rows = list(csv.DictReader(handle))

    wider_payload: dict[str, Any] | None = None
    sku_payload: dict[str, Any] | None = None
    if mode == "sku-targeted":
        wider_payload = fetch_order_items_for_denominator(
            date_from=date_from,
            date_to=date_to,
            max_pages=max_pages,
            page_size=page_size,
            shipment_search_mode=shipment_search_mode,
            shipment_type=shipment_type,
            date_filter=date_filter,
            mode="wider",
            lookback_days=lookback_days,
            max_skus=max_skus,
            test_sku=test_sku,
            sku_list_csv=sku_list_csv,
        )
        sku_payload = fetch_order_items_for_denominator(
            date_from=date_from,
            date_to=date_to,
            max_pages=max_pages,
            page_size=page_size,
            shipment_search_mode=shipment_search_mode,
            shipment_type=shipment_type,
            date_filter=date_filter,
            mode=mode,
            lookback_days=lookback_days,
            max_skus=max_skus,
            test_sku=test_sku,
            sku_list_csv=sku_list_csv,
        )
        combined_rows = list((wider_payload.get("rows") or [])) + list((sku_payload.get("rows") or []))
        rows = _dedupe_rows_with_fallback(combined_rows)
        payload = {
            "status": "SUCCESS_WITH_WARNINGS" if (wider_payload.get("warnings") or sku_payload.get("warnings")) else "SUCCESS",
            "date_from": date_from or "",
            "date_to": date_to or "",
            "effective_date_from": wider_payload.get("effective_date_from") or sku_payload.get("effective_date_from") or "",
            "effective_date_to": wider_payload.get("effective_date_to") or sku_payload.get("effective_date_to") or "",
            "rows": rows,
            "rows_seen": len(rows),
            "search_variant": wider_payload.get("search_variant") or {},
            "search_variants": list(wider_payload.get("search_variants") or []) + list(sku_payload.get("search_variants") or []),
            "sku_results": list(sku_payload.get("sku_results") or []),
            "mode": mode,
            "lookback_days": max(0, int(lookback_days or 0)),
            "target_sku_count": sku_payload.get("target_sku_count") or 0,
            "warnings": list(wider_payload.get("warnings") or []) + list(sku_payload.get("warnings") or []),
            "fetched_at": utc_now(),
        }
    else:
        payload = fetch_order_items_for_denominator(
            date_from=date_from,
            date_to=date_to,
            max_pages=max_pages,
            page_size=page_size,
            shipment_search_mode=shipment_search_mode,
            shipment_type=shipment_type,
            date_filter=date_filter,
            mode=mode,
            lookback_days=lookback_days,
            max_skus=max_skus,
            test_sku=test_sku,
            sku_list_csv=sku_list_csv,
        )
        rows = list(payload.get("rows") or [])

    calculated_at = utc_now()

    grouped: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    for row in rows:
        key = (_safe_text(row.get("fsn")), _safe_text(row.get("sku")), _safe_text(row.get("product_title")))
        grouped.setdefault(key, []).append(row)

    summary_rows: list[dict[str, Any]] = []
    for (fsn, sku, product_title), group_rows in sorted(grouped.items()):
        summary_rows.append(
            {
                "fsn": fsn,
                "sku": sku,
                "product_title": product_title,
                "order_item_count": len(group_rows),
                "delivered_or_shipped_count": sum(1 for row in group_rows if _is_delivered_or_shipped(row)),
                "cancelled_count": sum(1 for row in group_rows if _is_cancelled(row)),
                "courier_return_flag_count": sum(1 for row in group_rows if _has_courier_return(row)),
                "date_from": date_from or "",
                "date_to": date_to or "",
                "calculated_at": calculated_at,
            }
        )

    config = load_config()
    detail_path = _write_csv(rows, config.output_dir / DETAIL_OUTPUT_FILENAME, DETAIL_COLUMNS)
    summary_path = _write_csv(summary_rows, config.output_dir / SUMMARY_OUTPUT_FILENAME, SUMMARY_COLUMNS)
    denominator_status = "READY" if rows else "MISSING_DENOMINATOR"
    status = payload.get("status") if payload.get("status") else ("SUCCESS_WITH_WARNINGS" if payload.get("warnings") else "SUCCESS")
    sku_targeted_diagnostic = None
    if mode == "sku-targeted":
        before_rows = list((wider_payload.get("rows") or [])) if wider_payload else []
        sku_targeted_diagnostic = _write_sku_targeted_diagnostic(
            return_summary_rows=return_summary_rows,
            denominator_rows_before=before_rows,
            denominator_rows_after=rows,
            target_sku_count=payload.get("target_sku_count") or 0,
            sku_results=list(sku_payload.get("sku_results") or []) if sku_payload else [],
            warnings=list(payload.get("warnings") or []),
            order_item_rows_added=max(0, len(rows) - len(before_rows)),
        )
    summary_json = {
        "status": status,
        "date_from": date_from or "",
        "date_to": date_to or "",
        "effective_date_from": payload.get("effective_date_from") or "",
        "effective_date_to": payload.get("effective_date_to") or "",
        "denominator_mode": mode,
        "order_item_rows": len(rows),
        "summary_rows": len(summary_rows),
        "wider_mode_order_rows": len(wider_payload.get("rows") or []) if wider_payload else len(rows),
        "sku_targeted_order_rows": len(sku_payload.get("rows") or []) if sku_payload else 0,
        "sku_found_count": sum(1 for row in rows if _safe_text(row.get("sku"))),
        "fsn_found_count": sum(1 for row in rows if _safe_text(row.get("fsn"))),
        "denominator_status": denominator_status,
        "mode": mode,
        "lookback_days": max(0, int(lookback_days or 0)),
        "target_sku_count": payload.get("target_sku_count") or 0,
        "search_variant": payload.get("search_variant") or {},
        "output_paths": {
            "detail_csv": str(detail_path),
            "summary_csv": str(summary_path),
            "summary_json": str(config.output_dir / SUMMARY_JSON_FILENAME),
        },
        "warnings": payload.get("warnings") or ([] if rows else ["No working shipment/order search variant found."]),
        "calculated_at": calculated_at,
    }
    if sku_targeted_diagnostic:
        summary_json["sku_targeted_diagnostic"] = sku_targeted_diagnostic
        summary_json["output_paths"]["sku_targeted_diagnostic_json"] = sku_targeted_diagnostic["output_paths"]["diagnostic_json"]
        summary_json["output_paths"]["sku_targeted_diagnostic_csv"] = sku_targeted_diagnostic["output_paths"]["diagnostic_csv"]
    summary_json_path = _write_json(config.output_dir / SUMMARY_JSON_FILENAME, summary_json)
    summary_json["output_paths"]["summary_json"] = str(summary_json_path)
    return summary_json


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Read-only Flipkart shipment/order search diagnostic.")
    parser.add_argument("--date-from", required=True)
    parser.add_argument("--date-to", required=True)
    parser.add_argument("--page-size", type=int, default=5)
    parser.add_argument("--max-variants", type=int, default=20)
    parser.add_argument("--test-sku")
    parser.add_argument("--wider-date-from")
    parser.add_argument("--wider-date-to")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    report = run_order_search_diagnostic(
        date_from=args.date_from,
        date_to=args.date_to,
        page_size=args.page_size,
        max_variants=args.max_variants,
        test_sku=args.test_sku,
        wider_date_from=args.wider_date_from,
        wider_date_to=args.wider_date_to,
    )
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report.get("status") != "ERROR" else 1


if __name__ == "__main__":
    raise SystemExit(main())
