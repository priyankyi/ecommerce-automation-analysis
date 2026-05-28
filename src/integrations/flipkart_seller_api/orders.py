"""Read-only order and shipment lookup helpers."""

from __future__ import annotations

from typing import Any

from .client import FlipkartApiClient
from .db import json_hash, upsert, utc_now


def _pick(payload: dict[str, Any], *names: str) -> Any:
    for name in names:
        if name in payload:
            return payload.get(name)
    return None


def _cache_order_item(payload: dict[str, Any]) -> None:
    order_item_id = str(_pick(payload, "orderItemId", "order_item_id") or "")
    if not order_item_id:
        return
    row = {
        "order_item_id": order_item_id,
        "order_id": _pick(payload, "orderId", "order_id"),
        "shipment_id": _pick(payload, "shipmentId", "shipment_id"),
        "fsn": _pick(payload, "fsn"),
        "sku": _pick(payload, "sku"),
        "listing_id": _pick(payload, "listingId"),
        "product_title": _pick(payload, "title", "productTitle"),
        "quantity": _pick(payload, "quantity"),
        "selling_price": _pick(payload, "sellingPrice"),
        "total_price": _pick(payload, "totalPrice"),
        "shipping_charge": _pick(payload, "shippingCharge"),
        "customer_price": _pick(payload, "customerPrice"),
        "flipkart_discount": _pick(payload, "flipkartDiscount"),
        "order_status": _pick(payload, "orderStatus", "status"),
        "shipment_status": _pick(payload, "shipmentStatus"),
        "courier_return": _pick(payload, "courierReturn"),
        "order_date": _pick(payload, "orderDate", "createdAt"),
        "updated_at": _pick(payload, "updatedAt"),
        "location_id": _pick(payload, "locationId"),
        "fetched_at": utc_now(),
        "raw_json_hash": json_hash(payload),
    }
    upsert("api_order_items", row, ["order_item_id"])


def lookup_order_item(order_item_id: str) -> dict[str, Any]:
    client = FlipkartApiClient()
    result = client.get(f"/sellers/v3/shipments", params={"orderItemIds": order_item_id})
    _cache_payload(result.get("data"))
    return result


def lookup_order(order_id: str) -> dict[str, Any]:
    client = FlipkartApiClient()
    result = client.get(f"/sellers/v3/shipments", params={"orderIds": order_id})
    _cache_payload(result.get("data"))
    return result


def lookup_shipment(shipment_id: str) -> dict[str, Any]:
    client = FlipkartApiClient()
    result = client.get(f"/sellers/v3/shipments/{shipment_id}")
    _cache_payload(result.get("data"))
    return result


def fetch_shipments_by_sku_date_range(
    sku: str,
    date_from: str | None = None,
    date_to: str | None = None,
    max_pages: int = 1,
) -> dict[str, Any]:
    client = FlipkartApiClient()
    result = client.get(
        "/sellers/v3/shipments/filter",
        params={"sku": sku, "fromDate": date_from, "toDate": date_to, "pageSize": min(25, max_pages * 25)},
    )
    _cache_payload(result.get("data"))
    return result


def _cache_payload(payload: Any) -> None:
    if not payload:
        return
    items = payload if isinstance(payload, list) else []
    if isinstance(payload, dict):
        items = payload.get("shipments") or payload.get("orderItems") or payload.get("items") or [payload]
    for item in items:
        if isinstance(item, dict):
            order_items = item.get("orderItems") if isinstance(item.get("orderItems"), list) else [item]
            for order_item in order_items:
                if isinstance(order_item, dict):
                    merged = {**item, **order_item}
                    _cache_order_item(merged)

