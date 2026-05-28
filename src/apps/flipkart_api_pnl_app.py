"""Separate Streamlit app for Flipkart API Live Ops and Return Intelligence."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

import pandas as pd
import streamlit as st

from src.integrations.flipkart_seller_api.config import load_config


PAGES = [
    "API Health",
    "API Return Intelligence",
    "API P&L",
]

AUDIT_FILENAME = "flipkart_api_capability_audit.json"
ORDER_SEARCH_DIAGNOSTIC_FILENAME = "api_order_search_diagnostic.json"
RETURN_DETAIL_FILENAME = "api_return_intelligence_detail.csv"
RETURN_SUMMARY_FILENAME = "api_return_intelligence_summary.csv"
RETURN_SUMMARY_JSON_FILENAME = "api_return_intelligence_summary.json"
DENOMINATOR_SUMMARY_FILENAME = "api_order_denominator_summary.csv"
DENOMINATOR_JSON_FILENAME = "api_order_denominator_summary.json"
DENOMINATOR_DETAIL_FILENAME = "api_order_denominator_detail.csv"
RETURN_RATE_SUMMARY_FILENAME = "api_return_rate_summary.csv"
RETURN_RATE_JSON_FILENAME = "api_return_rate_summary.json"
OVERLAP_JSON_FILENAME = "api_return_rate_overlap_diagnostic.json"
MISSING_DENOMINATOR_FILENAME = "api_return_rate_missing_denominator.csv"
SKU_TARGETED_DIAGNOSTIC_JSON_FILENAME = "api_sku_targeted_denominator_diagnostic.json"
SKU_TARGETED_DIAGNOSTIC_CSV_FILENAME = "api_sku_targeted_denominator_diagnostic.csv"


def password_gate() -> bool:
    config = load_config()
    if not config.app_password:
        return True
    entered = st.sidebar.text_input("App password", type="password")
    return entered == config.app_password


def _output_dir() -> Path:
    return load_config().output_dir


def _safe_json_load(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def _load_csv_frame(filename: str) -> pd.DataFrame:
    path = _output_dir() / filename
    if not path.exists():
        return pd.DataFrame()
    try:
        return pd.read_csv(path)
    except Exception:
        return pd.DataFrame()


def _bool_text(value: Any) -> str:
    return "Yes" if bool(value) else "No"


def _safe_int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def main() -> None:
    st.set_page_config(page_title="Flipkart API P&L Console", layout="wide")
    st.title("Flipkart API P&L Console")
    st.caption("Isolated read-only API app. Reports-backed P&L stays disabled until Reports API access is available.")

    if not password_gate():
        st.warning("Password required.")
        return

    config = load_config()
    page = st.sidebar.radio("Page", PAGES)
    st.sidebar.write(config.public_summary())

    audit_path = _output_dir() / AUDIT_FILENAME
    summary_json_path = _output_dir() / RETURN_SUMMARY_JSON_FILENAME
    order_search_diagnostic_path = _output_dir() / ORDER_SEARCH_DIAGNOSTIC_FILENAME
    denominator_json_path = _output_dir() / DENOMINATOR_JSON_FILENAME
    detail_frame = _load_csv_frame(RETURN_DETAIL_FILENAME)
    summary_frame = _load_csv_frame(RETURN_SUMMARY_FILENAME)
    denominator_frame = _load_csv_frame(DENOMINATOR_SUMMARY_FILENAME)
    denominator_detail_frame = _load_csv_frame(DENOMINATOR_DETAIL_FILENAME)
    return_rate_frame = _load_csv_frame(RETURN_RATE_SUMMARY_FILENAME)
    audit = _safe_json_load(audit_path)
    summary_json = _safe_json_load(summary_json_path)
    order_search_diagnostic = _safe_json_load(order_search_diagnostic_path)
    denominator_json = _safe_json_load(denominator_json_path)
    return_rate_json = _safe_json_load(_output_dir() / RETURN_RATE_JSON_FILENAME)
    overlap_json = _safe_json_load(_output_dir() / OVERLAP_JSON_FILENAME)
    missing_denominator_frame = _load_csv_frame(MISSING_DENOMINATOR_FILENAME)
    sku_targeted_diagnostic = _safe_json_load(_output_dir() / SKU_TARGETED_DIAGNOSTIC_JSON_FILENAME)
    sku_targeted_diagnostic_frame = _load_csv_frame(SKU_TARGETED_DIAGNOSTIC_CSV_FILENAME)

    if page == "API Health":
        st.subheader("Token and endpoint health")
        if not audit:
            st.info("Run the capability audit first to populate health status.")
            return

        st.json(
            {
                "token_status": audit.get("token", {}).get("status"),
                "returns_customer_status": audit.get("returns_customer", {}).get("status"),
                "returns_courier_status": audit.get("returns_courier", {}).get("status"),
                "reports_status": audit.get("reports_api_status") or audit.get("reports", {}).get("status") or "UNAVAILABLE",
                "safe_to_build_live_ops": audit.get("safe_to_build_live_ops"),
                "safe_to_build_return_intelligence": audit.get("safe_to_build_return_intelligence"),
                "safe_to_build_pnl": audit.get("safe_to_build_pnl"),
            }
        )
        st.info("P&L remains disabled because Reports API access is blocked or unavailable.")
        st.caption(f"Audit file: {AUDIT_FILENAME}")

    elif page == "API Return Intelligence":
        st.subheader("API Return Intelligence")
        denominator_status = (return_rate_json or {}).get("denominator_status") or (denominator_json or {}).get("denominator_status") or "MISSING_DENOMINATOR"
        denominator_mode_used = (return_rate_json or {}).get("denominator_mode") or (denominator_json or {}).get("denominator_mode") or (sku_targeted_diagnostic or {}).get("denominator_mode") or "MISSING_DENOMINATOR"
        order_denominator_rows = _safe_int((denominator_json or {}).get("order_item_rows"))
        return_summary_rows = _safe_int((overlap_json or return_rate_json or {}).get("return_summary_rows"))
        denominator_summary_rows = _safe_int((overlap_json or return_rate_json or {}).get("denominator_summary_rows"))
        overlap_sku_count = _safe_int((overlap_json or return_rate_json or {}).get("overlap_sku_count"))
        overlap_fsn_count = _safe_int((overlap_json or return_rate_json or {}).get("overlap_fsn_count"))
        overlap_before = _safe_int((overlap_json or return_rate_json or {}).get("overlap_before"))
        overlap_after = _safe_int((overlap_json or return_rate_json or {}).get("overlap_after"))
        populated_rate_rows = _safe_int((overlap_json or return_rate_json or {}).get("populated_rate_rows"))
        missing_denominator_rows = _safe_int((overlap_json or return_rate_json or {}).get("missing_denominator_return_rows"))
        customer_rate_populated = _safe_int((return_rate_json or {}).get("customer_return_rate_populated_count"))
        courier_rate_populated = _safe_int((return_rate_json or {}).get("courier_return_rate_populated_count"))
        wider_mode_order_rows = _safe_int((return_rate_json or denominator_json or {}).get("wider_mode_order_rows"))
        sku_targeted_order_rows = _safe_int((return_rate_json or denominator_json or {}).get("sku_targeted_order_rows"))
        if denominator_detail_frame is not None and not denominator_detail_frame.empty and "denominator_source" in denominator_detail_frame.columns:
            wider_mode_order_rows = wider_mode_order_rows or int((denominator_detail_frame["denominator_source"].fillna("").isin(["wider", "standard"])).sum())
            sku_targeted_order_rows = sku_targeted_order_rows or int((denominator_detail_frame["denominator_source"].fillna("") == "sku-targeted").sum())
        customer_return_rows = _safe_int((summary_json or {}).get("customer_return_rows"))
        courier_return_rows = _safe_int((summary_json or {}).get("courier_return_rows"))
        total_return_rows = _safe_int((summary_json or {}).get("total_return_rows"))
        comments_found_count = _safe_int((summary_json or {}).get("comments_found_count"))

        if missing_denominator_rows:
            st.warning("Return counts/comments are available, but return % requires matching order denominator rows.")
        elif denominator_status == "MISSING_DENOMINATOR":
            st.warning("Return counts/comments are available, but return % requires matching order denominator rows.")
        else:
            st.success(f"Denominator status: {denominator_status}")

        if return_rate_json:
            st.caption(f"Date range: {return_rate_json.get('date_from') or ''} to {return_rate_json.get('date_to') or ''}")
        else:
            st.info("Run the return-rate build first to populate the safe output files.")

        metric_cols = st.columns(10)
        metric_cols[0].metric("Denominator mode", denominator_mode_used)
        metric_cols[1].metric("Order denominator rows", order_denominator_rows)
        metric_cols[2].metric("Wider rows", wider_mode_order_rows)
        metric_cols[3].metric("SKU-targeted rows", sku_targeted_order_rows)
        metric_cols[4].metric("Return summary rows", return_summary_rows)
        metric_cols[5].metric("Denominator summary rows", denominator_summary_rows)
        metric_cols[6].metric("Overlap SKU count", overlap_sku_count)
        metric_cols[7].metric("Overlap FSN count", overlap_fsn_count)
        metric_cols[8].metric("Populated rate rows", populated_rate_rows)
        metric_cols[9].metric("Missing denominator rows", missing_denominator_rows)
        extra_metric_cols = st.columns(4)
        extra_metric_cols[0].metric("Customer rate rows", customer_rate_populated)
        extra_metric_cols[1].metric("Courier rate rows", courier_rate_populated)
        extra_metric_cols[2].metric("Overlap before", overlap_before)
        extra_metric_cols[3].metric("Overlap after", overlap_after)

        st.caption("Customer return % is product/listing/QC risk. Courier return % is logistics/RTO risk. Total return % is operational pressure only.")
        st.caption(f"Customer return rows: {customer_return_rows} | Courier return rows: {courier_return_rows} | Total return rows: {total_return_rows} | Comments available: {comments_found_count}")
        if sku_targeted_diagnostic:
            st.caption(
                "SKU-targeted diagnostic: "
                f"requested={sku_targeted_diagnostic.get('sku_count_requested', 0)} "
                f"tested={sku_targeted_diagnostic.get('sku_count_tested', 0)} "
                f"success={sku_targeted_diagnostic.get('sku_success_count', 0)} "
                f"no_rows={sku_targeted_diagnostic.get('sku_no_rows_count', 0)} "
                f"errors={sku_targeted_diagnostic.get('sku_error_count', 0)}"
            )

        if order_search_diagnostic:
            best_variant = order_search_diagnostic.get("best_variant") or {}
            st.subheader("Latest order search diagnostic")
            st.json(
                {
                    "successful_variants": order_search_diagnostic.get("successful_variants"),
                    "best_variant_found": bool(best_variant.get("name")),
                    "best_variant": {
                        "name": best_variant.get("name") or "",
                        "endpoint": best_variant.get("endpoint") or "",
                        "order_item_rows_extracted": best_variant.get("order_item_rows_extracted") or 0,
                    },
                }
            )
        else:
            st.info("Run the order search diagnostic to populate the denominator search summary.")

        if return_rate_frame.empty:
            st.info("No return-rate rows found yet.")
        else:
            st.subheader("Return rate summary")
            rate_columns = [
                "fsn",
                "sku",
                "product_title",
                "denominator_status",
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
                "denominator_status",
            ]
            existing_rate_columns = [column for column in rate_columns if column in return_rate_frame.columns]
            st.dataframe(return_rate_frame[existing_rate_columns], use_container_width=True)

        if denominator_frame.empty:
            st.info("No denominator summary rows found yet.")
        else:
            st.subheader("Order denominator summary")
            st.dataframe(denominator_frame, use_container_width=True)

        if not missing_denominator_frame.empty:
            st.subheader("Missing denominator rows")
            missing_columns = [
                "fsn",
                "sku",
                "product_title",
                "denominator_status",
                "customer_return_count",
                "courier_return_count",
                "total_return_count",
                "top_customer_return_reason",
                "top_courier_return_reason",
            ]
            existing_missing_columns = [column for column in missing_columns if column in missing_denominator_frame.columns]
            st.dataframe(missing_denominator_frame[existing_missing_columns], use_container_width=True)

        if detail_frame.empty:
            st.info("No detail rows found yet.")
        else:
            st.subheader("Detail comments and reasons")
            detail_columns = [
                "return_source",
                "return_id",
                "order_item_id",
                "sku",
                "fsn",
                "product_title",
                "return_reason",
                "return_sub_reason",
                "comments",
                "comments_present",
                "join_status",
            ]
            existing_columns = [column for column in detail_columns if column in detail_frame.columns]
            st.dataframe(detail_frame[existing_columns], use_container_width=True)

        if not denominator_detail_frame.empty and "denominator_source" in denominator_detail_frame.columns:
            st.subheader("Denominator detail")
            denominator_columns = [
                "denominator_source",
                "denominator_target_sku",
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
                "quantity",
                "fetched_at",
            ]
            existing_denominator_columns = [column for column in denominator_columns if column in denominator_detail_frame.columns]
            st.dataframe(denominator_detail_frame[existing_denominator_columns], use_container_width=True)

        st.caption(f"Summary JSON: {RETURN_SUMMARY_JSON_FILENAME}")
        st.caption(f"Denominator summary JSON: {DENOMINATOR_JSON_FILENAME}")
        st.caption(f"Return-rate JSON: {RETURN_RATE_JSON_FILENAME}")
        st.caption(f"SKU-targeted diagnostic JSON: {SKU_TARGETED_DIAGNOSTIC_JSON_FILENAME}")
        st.caption(f"Order search diagnostic JSON: {ORDER_SEARCH_DIAGNOSTIC_FILENAME}")
        st.caption(f"Detail CSV: {RETURN_DETAIL_FILENAME}")

    else:
        st.subheader("API P&L")
        st.warning("Reports API access is blocked/unavailable. API P&L cannot be built yet.")
        if audit:
            st.json(
                {
                    "reports_status": audit.get("reports_api_status") or audit.get("reports", {}).get("status") or "UNAVAILABLE",
                    "safe_to_build_pnl": audit.get("safe_to_build_pnl"),
                }
            )


if __name__ == "__main__":
    main()
