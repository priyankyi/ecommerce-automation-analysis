"""Read-only listing probes and FSN/SKU mapping helpers."""

from __future__ import annotations

from typing import Any

from .client import FlipkartApiClient
from .db import json_hash, upsert, utc_now


def _pick(payload: dict[str, Any], *names: str) -> Any:
    for name in names:
        if name in payload:
            return payload.get(name)
    return None


def _listing_row(payload: dict[str, Any]) -> dict[str, Any]:
    sku = str(_pick(payload, "sku", "sellerSkuId", "seller_sku_id") or "")
    return {
        "sku": sku,
        "fsn": _pick(payload, "fsn", "productId"),
        "listing_id": _pick(payload, "listingId", "listing_id"),
        "product_title": _pick(payload, "productTitle", "title", "product_title"),
        "listing_status": _pick(payload, "status", "listingStatus"),
        "mrp": _pick(payload, "mrp"),
        "selling_price": _pick(payload, "sellingPrice", "selling_price"),
        "stock_count": _pick(payload, "stockCount", "availableStock"),
        "procurement_sla": _pick(payload, "procurementSla"),
        "procurement_type": _pick(payload, "procurementType"),
        "shipping_charge_local": _pick(payload, "shippingChargeLocal"),
        "shipping_charge_zonal": _pick(payload, "shippingChargeZonal"),
        "shipping_charge_national": _pick(payload, "shippingChargeNational"),
        "package_length": _pick(payload, "packageLength"),
        "package_breadth": _pick(payload, "packageBreadth"),
        "package_height": _pick(payload, "packageHeight"),
        "package_weight": _pick(payload, "packageWeight"),
        "fetched_at": utc_now(),
        "raw_json_hash": json_hash(payload),
    }


def search_listings_limited(max_results: int = 5) -> dict[str, Any]:
    client = FlipkartApiClient()
    result = client.get("/sellers/listings/v3/search", params={"pageSize": max_results})
    _cache_listing_payload(result.get("data"))
    return result


def get_listing_by_sku(sku: str) -> dict[str, Any]:
    client = FlipkartApiClient()
    result = client.get(f"/sellers/listings/v3/{sku}")
    _cache_listing_payload(result.get("data"))
    return result


def build_fsn_sku_mapping() -> dict[str, Any]:
    result = search_listings_limited(max_results=25)
    return {
        "status": result.get("status"),
        "message": result.get("message"),
        "source": "api_listings_cache",
    }


def _cache_listing_payload(payload: Any) -> None:
    if not payload:
        return
    items = payload if isinstance(payload, list) else payload.get("listings") if isinstance(payload, dict) else []
    if isinstance(items, dict):
        items = list(items.values())
    if isinstance(items, list):
        for item in items:
            if isinstance(item, dict):
                row = _listing_row(item)
                if row["sku"]:
                    upsert("api_listings", row, ["sku"])

