"""Separate Streamlit app for Flipkart API P&L and Live Ops."""

from __future__ import annotations

import json
from pathlib import Path

import streamlit as st

from src.integrations.flipkart_seller_api.config import load_config
from src.integrations.flipkart_seller_api.db import fetch_recent, init_db
from src.integrations.flipkart_seller_api.listings import get_listing_by_sku
from src.integrations.flipkart_seller_api.orders import lookup_order, lookup_order_item, lookup_shipment
from src.integrations.flipkart_seller_api.reports import run_reports_access_test
from src.integrations.flipkart_seller_api.return_intelligence import calculate_return_rates_for_fsn_sku, fetch_returns_by_date_range
from src.integrations.flipkart_seller_api.test_flipkart_api_capabilities import run_audit


PAGES = [
    "API Health",
    "Capability Audit",
    "Reports Access Test",
    "Live Order / Order Item Lookup",
    "FSN/SKU Return Intelligence",
    "Listing / Inventory Live Check",
    "API P&L Ledger",
    "API vs Existing Report Reconciliation",
]
AUDIT_FILENAME = "flipkart_api_capability_audit.json"


def password_gate() -> bool:
    config = load_config()
    if not config.app_password:
        return True
    entered = st.sidebar.text_input("App password", type="password")
    return entered == config.app_password


def _audit_path() -> Path:
    return load_config().output_dir / AUDIT_FILENAME


def _load_audit() -> dict | None:
    path = _audit_path()
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def _returns_endpoint_warning(audit: dict | None) -> str | None:
    if not audit:
        return None
    token_status = audit.get("token", {}).get("status")
    if token_status != "READY":
        return None
    for key in ("returns_customer", "returns_courier"):
        probe = audit.get(key, {})
        if probe.get("status") == "ENDPOINT_PERMISSION_DENIED" or probe.get("http_status") == 403:
            return f"{key.replace('_', ' ').title()} endpoint is blocked with 403 permission denied."
        if probe.get("status") == "NOT_FOUND" or probe.get("http_status") == 404:
            return f"{key.replace('_', ' ').title()} endpoint returned 404 and needs endpoint or seller-scope verification."
        if probe.get("status") == "INVALID_PARAMETERS" or probe.get("http_status") == 422:
            return f"{key.replace('_', ' ').title()} endpoint rejected the probe parameters."
    return None


def _comment_field_notice(audit: dict | None) -> str | None:
    if not audit:
        return None
    comment_fields = audit.get("comment_field_detection", {})
    if not comment_fields.get("customer_comment_available"):
        return "Customer comments not confirmed from API payload."
    return None


def main() -> None:
    st.set_page_config(page_title="Flipkart API P&L Console", layout="wide")
    st.title("Flipkart API P&L Console")
    st.caption("Isolated read-only API app. Reports-backed P&L stays disabled until Reports API access is verified.")
    if not password_gate():
        st.warning("Password required.")
        return

    init_db()
    page = st.sidebar.radio("Page", PAGES)
    config = load_config()
    st.sidebar.write(config.public_summary())
    audit = _load_audit()

    if page == "API Health":
        st.subheader("Latest capability audit")
        if not audit:
            st.info("Run capability audit first.")
            return
        st.json(audit)
        endpoint_warning = _returns_endpoint_warning(audit)
        if endpoint_warning:
            st.warning(endpoint_warning)
        comment_notice = _comment_field_notice(audit)
        if comment_notice:
            st.info(comment_notice)
        elif audit.get("comment_field_detection", {}).get("customer_comment_available"):
            st.success("Customer comments confirmed from API payload.")
        st.caption(f"Audit file: {AUDIT_FILENAME}")
        st.subheader("Recent health rows")
        st.dataframe(fetch_recent("api_health_check", 25), use_container_width=True)
    elif page == "Capability Audit":
        st.info("This runs only small probes and does not call Reports API unless requested.")
        date_from = st.text_input("Date from", "2026-05-01")
        date_to = st.text_input("Date to", "2026-05-02")
        max_results = st.number_input("Max results", min_value=1, max_value=25, value=5)
        include_reports = st.checkbox("Include reports probe", value=False)
        test_sku = st.text_input("Test SKU (optional)")
        test_order_item_id = st.text_input("Test Order Item ID (optional)")
        if st.button("Run capability audit"):
            args = type(
                "Args",
                (),
                {
                    "test_sku": test_sku or None,
                    "test_fsn": None,
                    "test_order_item_id": test_order_item_id or None,
                    "test_return_id": None,
                    "date_from": date_from or None,
                    "date_to": date_to or None,
                    "include_reports": include_reports,
                    "max_results": int(max_results),
                    "save_schema": "true",
                },
            )()
            st.json(run_audit(args))
    elif page == "Reports Access Test":
        st.warning("Reports API not verified. P&L ledger stays disabled until this passes.")
        date_from = st.text_input("Date from", "2026-05-01")
        date_to = st.text_input("Date to", "2026-05-02")
        if st.button("Run Reports API access probe"):
            st.json(run_reports_access_test(date_from, date_to))
    elif page == "Live Order / Order Item Lookup":
        lookup_type = st.selectbox("Lookup type", ["Order Item ID", "Order ID", "Shipment ID"])
        value = st.text_input("Lookup value")
        if st.button("Run lookup") and value:
            if lookup_type == "Order Item ID":
                st.json(_safe_display(lookup_order_item(value)))
            elif lookup_type == "Order ID":
                st.json(_safe_display(lookup_order(value)))
            else:
                st.json(_safe_display(lookup_shipment(value)))
        st.dataframe(fetch_recent("api_order_items", 50), use_container_width=True)
    elif page == "FSN/SKU Return Intelligence":
        source = st.selectbox("Return source", ["customer_return", "courier_return"])
        fsn = st.text_input("FSN")
        sku = st.text_input("SKU")
        date_from = st.text_input("Date from")
        date_to = st.text_input("Date to")
        if st.button("Fetch tiny return sample"):
            st.json(_safe_display(fetch_returns_by_date_range(source, date_from or None, date_to or None, 1)))
        if st.button("Calculate cached return rates"):
            st.json(calculate_return_rates_for_fsn_sku(fsn or None, sku or None, date_from or None, date_to or None))
        st.dataframe(fetch_recent("api_return_fsn_summary", 50), use_container_width=True)
    elif page == "Listing / Inventory Live Check":
        sku = st.text_input("SKU for listing check")
        if st.button("Fetch listing") and sku:
            st.json(_safe_display(get_listing_by_sku(sku)))
        st.dataframe(fetch_recent("api_listings", 50), use_container_width=True)
    elif page == "API P&L Ledger":
        if audit and audit.get("safe_to_build_pnl"):
            st.success("Reports access is safe enough for P&L builds.")
            st.dataframe(fetch_recent("api_pnl_ledger", 50), use_container_width=True)
        else:
            st.warning("P&L ledger is disabled until the latest capability audit marks reports safe_to_build_pnl true.")
    else:
        st.info("Reconciliation is a later phase. It will compare API cache with the existing report dashboard without writing to the current dashboard sheet.")
        st.dataframe(fetch_recent("api_vs_excel_reconciliation", 50), use_container_width=True)


def _safe_display(result: dict) -> dict:
    clean = {key: value for key, value in result.items() if key not in {"access_token"}}
    if "data" in clean:
        clean["data_schema"] = _schema(clean.pop("data"))
    return clean


def _schema(value):
    if isinstance(value, dict):
        return {key: type(item).__name__ for key, item in value.items()}
    if isinstance(value, list) and value and isinstance(value[0], dict):
        return {key: type(item).__name__ for key, item in value[0].items()}
    return type(value).__name__


if __name__ == "__main__":
    main()
