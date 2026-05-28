"""Separate Streamlit app for Flipkart API Live Ops and Return Intelligence."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

import pandas as pd
import streamlit as st

from src.integrations.flipkart_seller_api.cogs_join import (
    COGS_JOIN_SUMMARY_FILENAME,
    MONTHLY_SUMMARY_WITH_COGS_FILENAME,
)
from src.integrations.flipkart_seller_api.config import load_config
from src.integrations.flipkart_seller_api.monthly_sync import (
    MONTHLY_ORDERS_DETAIL_FILENAME,
    MONTHLY_RETURNS_DETAIL_FILENAME,
    MONTHLY_RUN_SUMMARY_JSON_FILENAME,
    MONTHLY_SUMMARY_FILENAME,
    RETURN_EVENT_DETAIL_FILENAME,
    RETURN_EVENT_SUMMARY_FILENAME,
    SALES_COHORT_ORDER_DETAIL_FILENAME,
    SALES_COHORT_SUMMARY_FILENAME,
)
from src.integrations.flipkart_seller_api.orders import lookup_order_item


PAGES = [
    "API Health",
    "API Return Intelligence Drilldown",
    "API Monthly Control Tower",
    "Order Item Lookup",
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
MONTHLY_SUMMARY_WITH_COGS_FILENAME_ALIAS = MONTHLY_SUMMARY_WITH_COGS_FILENAME
COGS_JOIN_SUMMARY_JSON_FILENAME = COGS_JOIN_SUMMARY_FILENAME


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


def _load_order_item_lookup_sample() -> str:
    frame = _load_csv_frame(RETURN_DETAIL_FILENAME)
    if frame.empty or "order_item_id" not in frame.columns:
        return ""
    order_item_ids = frame["order_item_id"].fillna("").astype(str).str.strip()
    order_item_ids = order_item_ids[order_item_ids.ne("") & order_item_ids.ne("nan")]
    if order_item_ids.empty:
        return ""
    return order_item_ids.iloc[0]


def _bool_text(value: Any) -> str:
    return "Yes" if bool(value) else "No"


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


def _safe_text(value: Any) -> str:
    if value is None:
        return ""
    text = str(value).strip()
    return "" if text.lower() == "nan" else text


def _format_percentage(value: Any) -> str:
    if value in (None, ""):
        return ""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return ""
    return f"{number:.2%}"


def _load_required_outputs() -> dict[str, bool]:
    required_files = [
        RETURN_DETAIL_FILENAME,
        RETURN_SUMMARY_FILENAME,
        RETURN_RATE_SUMMARY_FILENAME,
        OVERLAP_JSON_FILENAME,
        MISSING_DENOMINATOR_FILENAME,
        DENOMINATOR_SUMMARY_FILENAME,
    ]
    return {filename: (_output_dir() / filename).exists() for filename in required_files}


def _load_monthly_required_outputs() -> dict[str, bool]:
    required_files = [
        MONTHLY_ORDERS_DETAIL_FILENAME,
        MONTHLY_RETURNS_DETAIL_FILENAME,
        RETURN_EVENT_DETAIL_FILENAME,
        RETURN_EVENT_SUMMARY_FILENAME,
        SALES_COHORT_ORDER_DETAIL_FILENAME,
        SALES_COHORT_SUMMARY_FILENAME,
        MONTHLY_SUMMARY_FILENAME,
        MONTHLY_RUN_SUMMARY_JSON_FILENAME,
    ]
    return {filename: (_output_dir() / filename).exists() for filename in required_files}


def _load_cogs_join_outputs() -> dict[str, bool]:
    required_files = [
        MONTHLY_SUMMARY_WITH_COGS_FILENAME_ALIAS,
        COGS_JOIN_SUMMARY_JSON_FILENAME,
    ]
    return {filename: (_output_dir() / filename).exists() for filename in required_files}


def _show_return_intelligence_help() -> None:
    st.info("Run return intelligence first.")
    st.code(
        ".\\run_flipkart_api_return_intelligence.ps1\n"
        ".\\run_flipkart_api_order_denominator_wider.ps1\n"
        ".\\run_flipkart_api_order_denominator_sku_targeted.ps1\n"
        ".\\run_flipkart_api_return_rates.ps1",
        language="powershell",
    )


def _show_monthly_sync_help() -> None:
    st.info("Run the monthly API sync first.")
    st.code(
        ".\\run_flipkart_api_monthly_sync.ps1\n"
        ".\\run_flipkart_api_monthly_sync_large.ps1",
        language="powershell",
    )


def _contains_text(frame: pd.DataFrame, column: str, text: str) -> pd.Series:
    if frame.empty or column not in frame.columns or not text:
        return pd.Series([True] * len(frame), index=frame.index)
    return frame[column].fillna("").astype(str).str.contains(text, case=False, na=False)


def _apply_summary_filters(
    frame: pd.DataFrame,
    fsn_search: str,
    sku_search: str,
    return_source_filter: str,
    denominator_status_filter: str,
    risk_filter: list[str],
) -> pd.DataFrame:
    if frame.empty:
        return frame

    filtered = frame.copy()
    if fsn_search:
        filtered = filtered[_contains_text(filtered, "fsn", fsn_search)]
    if sku_search:
        filtered = filtered[_contains_text(filtered, "sku", sku_search)]
    if return_source_filter != "all" and "return_source" in filtered.columns:
        filtered = filtered[filtered["return_source"].fillna("").astype(str).str.lower() == return_source_filter]
    if denominator_status_filter != "all" and "denominator_status" in filtered.columns:
        filtered = filtered[filtered["denominator_status"].fillna("").astype(str).str.upper() == denominator_status_filter]
    if risk_filter:
        risk_columns = [column for column in ("customer_return_risk_level", "courier_return_risk_level") if column in filtered.columns]
        if risk_columns:
            mask = pd.Series([False] * len(filtered), index=filtered.index)
            for column in risk_columns:
                mask = mask | filtered[column].fillna("").astype(str).isin(risk_filter)
            filtered = filtered[mask]
    return filtered


def _apply_detail_filters(frame: pd.DataFrame, fsn_search: str, sku_search: str, return_source_filter: str) -> pd.DataFrame:
    if frame.empty:
        return frame
    filtered = frame.copy()
    if fsn_search:
        filtered = filtered[_contains_text(filtered, "fsn", fsn_search)]
    if sku_search:
        filtered = filtered[_contains_text(filtered, "sku", sku_search)]
    if return_source_filter != "all" and "return_source" in filtered.columns:
        filtered = filtered[filtered["return_source"].fillna("").astype(str).str.lower() == return_source_filter]
    return filtered


def _display_rate_frame(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return frame

    display_frame = frame.copy()
    rate_columns = ["customer_return_rate", "courier_return_rate", "total_return_rate"]
    for column in rate_columns:
        if column in display_frame.columns:
            display_frame[column] = display_frame[column].astype("object")
    for index, row in display_frame.iterrows():
        denominator_status = _safe_text(row.get("denominator_status")).upper()
        for column in rate_columns:
            if column not in display_frame.columns:
                continue
            value = row.get(column)
            if denominator_status == "MISSING_DENOMINATOR" or value in (None, ""):
                display_frame.at[index, column] = ""
            else:
                display_frame.at[index, column] = _format_percentage(value)
    return display_frame


def _display_monthly_rate_frame(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return frame
    display_frame = frame.copy()
    for column in ("customer_return_rate", "courier_return_rate", "total_return_rate"):
        if column in display_frame.columns:
            display_frame[column] = display_frame[column].astype("object")
            for index, row in display_frame.iterrows():
                value = row.get(column)
                if value in (None, "") or _safe_text(row.get("denominator_status")).upper() == "MISSING_DENOMINATOR":
                    display_frame.at[index, column] = ""
                else:
                    display_frame.at[index, column] = _format_percentage(value)
    return display_frame


def _prepare_display_frame(frame: pd.DataFrame, string_columns: list[str] | None = None) -> pd.DataFrame:
    if frame.empty:
        return frame

    display_frame = frame.copy()
    for column in string_columns or []:
        if column in display_frame.columns:
            display_frame[column] = display_frame[column].fillna("").astype(str)
    return display_frame


def _find_order_lookup_detail(order_item_id: str) -> pd.DataFrame:
    frame = _load_csv_frame(RETURN_DETAIL_FILENAME)
    if frame.empty or "order_item_id" not in frame.columns:
        return pd.DataFrame()
    matches = frame[frame["order_item_id"].fillna("").astype(str) == order_item_id].copy()
    return matches


def _load_monthly_frame(filename: str) -> pd.DataFrame:
    return _load_csv_frame(filename)


def _load_monthly_json() -> dict[str, Any] | None:
    return _safe_json_load(_output_dir() / MONTHLY_RUN_SUMMARY_JSON_FILENAME)


def _monthly_filter_series(frame: pd.DataFrame, column: str, text: str) -> pd.Series:
    if frame.empty or column not in frame.columns or not text:
        return pd.Series([True] * len(frame), index=frame.index)
    return frame[column].fillna("").astype(str).str.contains(text, case=False, na=False)


def _apply_monthly_summary_filters(
    frame: pd.DataFrame,
    fsn_search: str,
    sku_search: str,
    title_search: str,
    customer_risk_filter: list[str],
    courier_risk_filter: list[str],
    suggested_action_filter: list[str],
    denominator_status_filter: list[str],
) -> pd.DataFrame:
    if frame.empty:
        return frame
    filtered = frame.copy()
    if fsn_search:
        filtered = filtered[_monthly_filter_series(filtered, "fsn", fsn_search)]
    if sku_search:
        filtered = filtered[_monthly_filter_series(filtered, "sku", sku_search)]
    if title_search:
        filtered = filtered[_monthly_filter_series(filtered, "product_title", title_search)]
    if customer_risk_filter and "customer_return_risk_level" in filtered.columns:
        filtered = filtered[filtered["customer_return_risk_level"].fillna("").astype(str).isin(customer_risk_filter)]
    if courier_risk_filter and "courier_return_risk_level" in filtered.columns:
        filtered = filtered[filtered["courier_return_risk_level"].fillna("").astype(str).isin(courier_risk_filter)]
    if suggested_action_filter and "suggested_action" in filtered.columns:
        filtered = filtered[filtered["suggested_action"].fillna("").astype(str).isin(suggested_action_filter)]
    if denominator_status_filter and "denominator_status" in filtered.columns:
        filtered = filtered[filtered["denominator_status"].fillna("").astype(str).isin(denominator_status_filter)]
    return filtered


def _render_monthly_status_cards(run_summary: dict[str, Any] | None, summary_frame: pd.DataFrame) -> None:
    total_order_qty = _safe_float(summary_frame["ordered_qty"].fillna(0).sum()) if "ordered_qty" in summary_frame.columns and not summary_frame.empty else 0.0
    customer_return_qty = _safe_float(summary_frame["customer_return_qty"].fillna(0).sum()) if "customer_return_qty" in summary_frame.columns and not summary_frame.empty else 0.0
    courier_return_qty = _safe_float(summary_frame["courier_return_qty"].fillna(0).sum()) if "courier_return_qty" in summary_frame.columns and not summary_frame.empty else 0.0
    total_return_qty = _safe_float(summary_frame["total_return_qty"].fillna(0).sum()) if "total_return_qty" in summary_frame.columns and not summary_frame.empty else 0.0
    denominator_metrics = (run_summary or {}).get("denominator_metrics") or {}
    populated_rate_count = _safe_int((run_summary or {}).get("customer_return_rate_populated_count") or denominator_metrics.get("customer_return_rate_populated_count"))
    courier_populated_rate_count = _safe_int((run_summary or {}).get("courier_return_rate_populated_count") or denominator_metrics.get("courier_return_rate_populated_count"))
    ready_denominator_rows = _safe_int((run_summary or {}).get("ready_denominator_summary_rows") or denominator_metrics.get("ready_denominator_summary_rows"))
    partial_denominator_rows = _safe_int((run_summary or {}).get("partial_denominator_summary_rows") or denominator_metrics.get("partial_denominator_summary_rows"))
    missing_denominator_rows = _safe_int((run_summary or {}).get("missing_denominator_summary_rows") or (run_summary or {}).get("missing_denominator_rows") or denominator_metrics.get("missing_denominator_summary_rows"))
    critical_customer_count = 0
    high_courier_count = 0
    if not summary_frame.empty:
        if "customer_return_risk_level" in summary_frame.columns:
            critical_customer_count = int(summary_frame["customer_return_risk_level"].fillna("").astype(str).eq("Critical Customer Return Risk").sum())
        if "courier_return_risk_level" in summary_frame.columns:
            high_courier_count = int(summary_frame["courier_return_risk_level"].fillna("").astype(str).eq("High Courier/Logistics Risk").sum())

    cols = st.columns(10)
    cols[0].metric("Total order qty", f"{total_order_qty:.0f}")
    cols[1].metric("Customer return qty", f"{customer_return_qty:.0f}")
    cols[2].metric("Courier return qty", f"{courier_return_qty:.0f}")
    cols[3].metric("Total return qty", f"{total_return_qty:.0f}")
    cols[4].metric("Customer rate populated", str(populated_rate_count))
    cols[5].metric("Courier rate populated", str(courier_populated_rate_count))
    cols[6].metric("Ready denominator rows", str(ready_denominator_rows))
    cols[7].metric("Partial denominator rows", str(partial_denominator_rows))
    cols[8].metric("Missing denominator rows", str(missing_denominator_rows))
    cols[9].metric("Critical / High risk FSNs", f"{critical_customer_count} / {high_courier_count}")

    denominator_distribution = denominator_metrics.get("denominator_status_distribution") or (run_summary or {}).get("denominator_status_distribution") or {}
    if denominator_distribution:
        st.caption(f"Denominator status distribution: {json.dumps(denominator_distribution, sort_keys=True)}")


def _render_cogs_status_cards(cogs_summary: dict[str, Any] | None, summary_frame: pd.DataFrame) -> None:
    cogs_ready_count = _safe_int((cogs_summary or {}).get("cogs_ready_count"))
    cogs_pending_count = _safe_int((cogs_summary or {}).get("cogs_pending_count"))
    cogs_invalid_count = _safe_int((cogs_summary or {}).get("cogs_invalid_count"))
    margin_ready_count = _safe_int((cogs_summary or {}).get("margin_ready_count"))

    if cogs_ready_count == 0 and not summary_frame.empty and "cogs_status" in summary_frame.columns:
        cogs_ready_count = int(summary_frame["cogs_status"].fillna("").astype(str).eq("COGS_READY").sum())
    if cogs_pending_count == 0 and not summary_frame.empty and "cogs_status" in summary_frame.columns:
        cogs_pending_count = int(summary_frame["cogs_status"].fillna("").astype(str).eq("COGS_PENDING").sum())
    if cogs_invalid_count == 0 and not summary_frame.empty and "cogs_status" in summary_frame.columns:
        cogs_invalid_count = int(summary_frame["cogs_status"].fillna("").astype(str).eq("COGS_INVALID").sum())
    if margin_ready_count == 0 and not summary_frame.empty and "profit_readiness" in summary_frame.columns:
        margin_ready_count = int(summary_frame["profit_readiness"].fillna("").astype(str).eq("READY_FOR_MARGIN_CHECK").sum())

    cols = st.columns(4)
    cols[0].metric("COGS ready", str(cogs_ready_count))
    cols[1].metric("COGS pending", str(cogs_pending_count))
    cols[2].metric("COGS invalid", str(cogs_invalid_count))
    cols[3].metric("Margin ready", str(margin_ready_count))

    if cogs_ready_count == 0:
        st.warning("No COGS matched. Export missing COGS template, fill costs, then rerun COGS join.")
        st.code(
            ".\\run_flipkart_api_export_missing_cogs.ps1\n"
            ".\\run_flipkart_api_cogs_join.ps1",
            language="powershell",
        )


def _render_monthly_sync_diagnostics(run_summary: dict[str, Any] | None) -> None:
    if not run_summary:
        return

    pagination = run_summary.get("pagination_diagnostics") or {}
    joins = run_summary.get("join_diagnostics") or {}
    join_cache = run_summary.get("join_cache") or {}
    denominator_metrics = run_summary.get("denominator_metrics") or {}
    completeness_status = _safe_text(run_summary.get("completeness_status")) or "PARTIAL_UNKNOWN"
    caps_reached = any(
        bool(pagination.get(key))
        for key in ("order_cap_reached", "customer_return_cap_reached", "courier_return_cap_reached")
    )
    status_cols = st.columns(11)
    status_cols[0].metric("Completeness", completeness_status)
    status_cols[1].metric("Order stop", _safe_text(run_summary.get("order_pagination_stop_reason")) or _safe_text(pagination.get("order_pagination_stop_reason")))
    status_cols[2].metric("Order HTTP", str(_safe_int(run_summary.get("order_last_http_status") or pagination.get("order_last_http_status"))))
    status_cols[3].metric("Customer stop", _safe_text(run_summary.get("customer_return_pagination_stop_reason")) or _safe_text(pagination.get("customer_return_pagination_stop_reason")))
    status_cols[4].metric("Customer HTTP", str(_safe_int(run_summary.get("customer_return_last_http_status") or pagination.get("customer_return_last_http_status"))))
    status_cols[5].metric("Courier stop", _safe_text(run_summary.get("courier_return_pagination_stop_reason")) or _safe_text(pagination.get("courier_return_pagination_stop_reason")))
    status_cols[6].metric("Courier HTTP", str(_safe_int(run_summary.get("courier_return_last_http_status") or pagination.get("courier_return_last_http_status"))))
    status_cols[7].metric("Caps reached", _bool_text(caps_reached))
    status_cols[8].metric("Join cap reached", _bool_text(joins.get("join_cap_reached")))
    status_cols[9].metric("Join cache hits", str(_safe_int(join_cache.get("cache_hit_count"))))
    status_cols[10].metric("Join required / completed", f"{_safe_int(joins.get('distinct_order_item_join_required'))} / {_safe_int(joins.get('distinct_order_item_join_completed'))}")

    if completeness_status != "COMPLETE_WITHIN_CAPS":
        st.warning(f"Monthly sync is partial: {completeness_status}.")
    if _safe_text(run_summary.get("order_pagination_stop_reason")) == "NEXT_URL_MISSING_WHILE_HAS_MORE" or _safe_text(pagination.get("order_pagination_stop_reason")) == "NEXT_URL_MISSING_WHILE_HAS_MORE":
        st.warning("Order pagination stopped because nextUrl was missing while hasMore was seen.")
    if _safe_text(run_summary.get("customer_return_pagination_stop_reason")) == "NEXT_URL_MISSING_WHILE_HAS_MORE" or _safe_text(pagination.get("customer_return_pagination_stop_reason")) == "NEXT_URL_MISSING_WHILE_HAS_MORE":
        st.warning("Customer return pagination stopped because nextUrl was missing while hasMore was seen.")
    if _safe_text(run_summary.get("courier_return_pagination_stop_reason")) == "NEXT_URL_MISSING_WHILE_HAS_MORE" or _safe_text(pagination.get("courier_return_pagination_stop_reason")) == "NEXT_URL_MISSING_WHILE_HAS_MORE":
        st.warning("Courier return pagination stopped because nextUrl was missing while hasMore was seen.")
    if _safe_bool(run_summary.get("return_cap_reached_any")):
        st.warning("Return page cap was reached for at least one return source.")
    if _safe_bool(joins.get("join_cap_reached")):
        st.warning("Join cap was reached before all distinct order_item_id values were resolved.")
    if denominator_metrics.get("denominator_status_distribution"):
        st.caption(f"Denominator status distribution: {json.dumps(denominator_metrics.get('denominator_status_distribution'), sort_keys=True)}")
    st.caption(
        f"Live join lookups attempted: {_safe_int(join_cache.get('live_join_lookups_attempted'))} | "
        f"Join cache hits: {_safe_int(join_cache.get('cache_hit_count'))} | "
        f"Distinct join required: {_safe_int(joins.get('distinct_order_item_join_required'))} | "
        f"Distinct join completed: {_safe_int(joins.get('distinct_order_item_join_completed'))}"
    )


def _render_return_event_intelligence(
    run_summary: dict[str, Any] | None,
    return_event_summary_frame: pd.DataFrame,
    return_event_detail_frame: pd.DataFrame,
) -> None:
    st.info("Return event view shows returns raised in the selected date range.")
    view = (run_summary or {}).get("return_event_view") or {}
    cols = st.columns(5)
    cols[0].metric("Return event rows", str(_safe_int(view.get("rows") or len(return_event_detail_frame))))
    cols[1].metric("Summary rows", str(_safe_int(view.get("summary_rows") or len(return_event_summary_frame))))
    cols[2].metric("Comments", str(_safe_int(view.get("comments_count"))))
    cols[3].metric("Customer returns", str(_safe_int(view.get("customer_return_rows"))))
    cols[4].metric("Courier returns", str(_safe_int(view.get("courier_return_rows"))))
    st.caption("No true return rate is claimed in the return event view.")

    summary_columns = [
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
    ]
    existing_summary_columns = [column for column in summary_columns if column in return_event_summary_frame.columns]
    if return_event_summary_frame.empty:
        st.info("No return event summary rows are available.")
    else:
        st.dataframe(
            _prepare_display_frame(
                return_event_summary_frame[existing_summary_columns],
                string_columns=existing_summary_columns,
            ),
            use_container_width=True,
        )

    st.subheader("Return Event Detail")
    detail_columns = [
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
        "created_at",
        "modified_at",
        "completed_at",
        "tracking_id",
        "join_status",
    ]
    existing_detail_columns = [column for column in detail_columns if column in return_event_detail_frame.columns]
    if return_event_detail_frame.empty:
        st.info("No return event detail rows are available.")
    else:
        st.dataframe(
            _prepare_display_frame(
                return_event_detail_frame[existing_detail_columns],
                string_columns=existing_detail_columns,
            ),
            use_container_width=True,
        )


def _render_sales_cohort_return_rate(
    run_summary: dict[str, Any] | None,
    sales_cohort_summary_frame: pd.DataFrame,
    sales_cohort_orders_frame: pd.DataFrame,
) -> None:
    st.info("Sales cohort view estimates return rate for order items in selected date range.")
    view = (run_summary or {}).get("sales_cohort_view") or {}
    cols = st.columns(5)
    cols[0].metric("Order rows", str(_safe_int(view.get("order_rows") or len(sales_cohort_orders_frame))))
    cols[1].metric("Summary rows", str(_safe_int(view.get("summary_rows") or len(sales_cohort_summary_frame))))
    cols[2].metric("Customer rates populated", str(_safe_int(view.get("customer_return_rate_populated_count"))))
    cols[3].metric("Courier rates populated", str(_safe_int(view.get("courier_return_rate_populated_count"))))
    cols[4].metric("Denominator rows", str(_safe_int((run_summary or {}).get("ready_denominator_summary_rows") or 0)))
    st.caption("Customer and courier return rates only appear when the cohort denominator is ready.")

    summary_columns = [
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
        "customer_return_risk_level",
        "courier_return_risk_level",
        "total_return_pressure_level",
        "denominator_status",
        "cohort_status",
    ]
    existing_summary_columns = [column for column in summary_columns if column in sales_cohort_summary_frame.columns]
    if sales_cohort_summary_frame.empty:
        st.info("No sales cohort summary rows are available.")
    else:
        st.dataframe(
            _display_monthly_rate_frame(
                _prepare_display_frame(
                    sales_cohort_summary_frame[existing_summary_columns],
                    string_columns=existing_summary_columns,
                )
            ),
            use_container_width=True,
        )

    st.subheader("Sales Cohort Detail")
    detail_columns = [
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
        "customer_return_count",
        "courier_return_count",
        "total_return_count",
        "return_join_status",
    ]
    existing_detail_columns = [column for column in detail_columns if column in sales_cohort_orders_frame.columns]
    if sales_cohort_orders_frame.empty:
        st.info("No sales cohort order detail rows are available.")
    else:
        st.dataframe(
            _prepare_display_frame(
                sales_cohort_orders_frame[existing_detail_columns],
                string_columns=existing_detail_columns,
            ),
            use_container_width=True,
        )


def _render_monthly_drilldown(summary_frame: pd.DataFrame, orders_frame: pd.DataFrame, returns_frame: pd.DataFrame) -> None:
    if summary_frame.empty:
        st.info("No summary rows available for drilldown.")
        return

    display_options = []
    option_map: dict[str, int] = {}
    for index, row in summary_frame.reset_index(drop=True).iterrows():
        label = f"{_safe_text(row.get('fsn'))} | {_safe_text(row.get('sku'))} | {_safe_text(row.get('product_title'))}"
        display_options.append(label)
        option_map[label] = index

    selected_label = st.selectbox("Select FSN/SKU", display_options, key="api_monthly_control_tower_selected_row")
    selected_row = summary_frame.reset_index(drop=True).iloc[option_map[selected_label]]
    selected_fsn = _safe_text(selected_row.get("fsn"))
    selected_sku = _safe_text(selected_row.get("sku"))

    st.subheader("Decision Explanation")
    st.write(_safe_text(selected_row.get("suggested_action")) or "No suggested action available.")
    st.caption(_safe_text(selected_row.get("action_reason")))

    missing_flags = pd.DataFrame(
        [
            {
                "flag": "COGS missing",
                "status": _safe_text(selected_row.get("cogs_status")) or "COGS_PENDING",
            },
            {
                "flag": "Google demand missing",
                "status": _safe_text(selected_row.get("google_demand_status")) or "GOOGLE_DEMAND_PENDING",
            },
            {
                "flag": "Reports API blocked",
                "status": _safe_text(selected_row.get("pnl_status")) or "PNL_UNAVAILABLE_REPORTS_API_BLOCKED",
            },
            {
                "flag": "Denominator status",
                "status": _safe_text(selected_row.get("denominator_status")) or "MISSING_DENOMINATOR",
            },
        ]
    )
    st.dataframe(missing_flags, use_container_width=True, hide_index=True)

    order_matches = pd.DataFrame()
    if not orders_frame.empty and {"fsn", "sku"}.issubset(orders_frame.columns):
        order_matches = orders_frame[
            orders_frame["fsn"].fillna("").astype(str).eq(selected_fsn)
            & orders_frame["sku"].fillna("").astype(str).eq(selected_sku)
        ].copy()

    return_matches = pd.DataFrame()
    if not returns_frame.empty and {"fsn", "sku"}.issubset(returns_frame.columns):
        return_matches = returns_frame[
            returns_frame["fsn"].fillna("").astype(str).eq(selected_fsn)
            & returns_frame["sku"].fillna("").astype(str).eq(selected_sku)
        ].copy()

    st.subheader("Orders For Selected FSN/SKU")
    if order_matches.empty:
        st.info("No matching orders found in the monthly order detail file.")
    else:
        order_columns = [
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
        ]
        existing_order_columns = [column for column in order_columns if column in order_matches.columns]
        st.dataframe(_prepare_display_frame(order_matches[existing_order_columns], string_columns=existing_order_columns), use_container_width=True)

    st.subheader("Returns For Selected FSN/SKU")
    if return_matches.empty:
        st.info("No matching returns found in the monthly return detail file.")
    else:
        return_columns = [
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
            "join_status",
        ]
        existing_return_columns = [column for column in return_columns if column in return_matches.columns]
        st.dataframe(_prepare_display_frame(return_matches[existing_return_columns], string_columns=existing_return_columns), use_container_width=True)

    st.caption(
        "Customer return rate = product/listing/QC risk. Courier return rate = logistics/RTO risk. "
        "Total return rate = operational pressure only. COGS and Google demand are not from Flipkart API and must be joined later."
    )


def _render_monthly_control_tower() -> None:
    st.subheader("API Monthly Control Tower")
    monthly_flags = _load_monthly_required_outputs()
    cogs_flags = _load_cogs_join_outputs()
    run_summary = _load_monthly_json()
    cogs_join_summary = _safe_json_load(_output_dir() / COGS_JOIN_SUMMARY_JSON_FILENAME)
    return_event_detail_frame = _load_monthly_frame(RETURN_EVENT_DETAIL_FILENAME)
    return_event_summary_frame = _load_monthly_frame(RETURN_EVENT_SUMMARY_FILENAME)
    sales_cohort_orders_frame = _load_monthly_frame(SALES_COHORT_ORDER_DETAIL_FILENAME)
    sales_cohort_summary_frame = _load_monthly_frame(SALES_COHORT_SUMMARY_FILENAME)
    legacy_summary_frame = _load_monthly_frame(MONTHLY_SUMMARY_FILENAME)
    cogs_summary_frame = _load_monthly_frame(MONTHLY_SUMMARY_WITH_COGS_FILENAME_ALIAS)

    if not all(monthly_flags.values()):
        _show_monthly_sync_help()
        st.caption("Monthly outputs missing: " + ", ".join(sorted(name for name, exists in monthly_flags.items() if not exists)))
        return

    summary_frame = (
        cogs_summary_frame
        if (cogs_flags or {}).get(MONTHLY_SUMMARY_WITH_COGS_FILENAME_ALIAS)
        else sales_cohort_summary_frame
        if not sales_cohort_summary_frame.empty
        else legacy_summary_frame
    )
    st.caption(
        f"date_from: {_safe_text((run_summary or {}).get('date_from'))} | "
        f"date_to: {_safe_text((run_summary or {}).get('date_to'))} | "
        f"last sync time: {_safe_text((run_summary or {}).get('calculated_at') or (run_summary or {}).get('generated_at'))} | "
        f"order rows: {_safe_int((run_summary or {}).get('sales_cohort_order_rows') or (run_summary or {}).get('order_rows'))} | "
        f"return event rows: {_safe_int((run_summary or {}).get('return_event_rows') or (run_summary or {}).get('return_rows'))} | "
        f"summary rows: {_safe_int((run_summary or {}).get('summary_rows'))}"
    )
    st.caption(
        f"order stop: {_safe_text((run_summary or {}).get('order_pagination_stop_reason'))} | "
        f"customer stop: {_safe_text((run_summary or {}).get('customer_return_pagination_stop_reason'))} | "
        f"courier stop: {_safe_text((run_summary or {}).get('courier_return_pagination_stop_reason'))} | "
        f"join cache hits: {_safe_int((run_summary or {}).get('join_cache', {}).get('cache_hit_count'))} | "
        f"live join lookups: {_safe_int((run_summary or {}).get('join_cache', {}).get('live_join_lookups_attempted'))}"
    )
    st.info("COGS is internal/manual data. Flipkart API does not provide purchase cost. P&L remains unavailable because Reports API is blocked.")
    st.code(".\\run_flipkart_api_monthly_sync_large.ps1", language="powershell")
    if not all(cogs_flags.values()):
        st.info("Run the manual COGS join when data is ready.")

    _render_cogs_status_cards(cogs_join_summary, summary_frame)

    cogs_status_options = sorted(
        {
            _safe_text(value)
            for value in summary_frame["cogs_status"].dropna().unique()
            if _safe_text(value)
        }
    ) if "cogs_status" in summary_frame.columns else []
    profit_readiness_options = sorted(
        {
            _safe_text(value)
            for value in summary_frame["profit_readiness"].dropna().unique()
            if _safe_text(value)
        }
    ) if "profit_readiness" in summary_frame.columns else []
    provisional_action_options = sorted(
        {
            _safe_text(value)
            for value in summary_frame["provisional_action"].dropna().unique()
            if _safe_text(value)
        }
    ) if "provisional_action" in summary_frame.columns else []
    decision_confidence_options = sorted(
        {
            _safe_text(value)
            for value in summary_frame["decision_confidence"].dropna().unique()
            if _safe_text(value)
        }
    ) if "decision_confidence" in summary_frame.columns else []

    cogs_status_filter = (
        st.multiselect("cogs_status filter", cogs_status_options, default=cogs_status_options, key="api_monthly_cogs_status_filter")
        if cogs_status_options
        else []
    )
    profit_readiness_filter = (
        st.multiselect(
            "profit_readiness filter",
            profit_readiness_options,
            default=profit_readiness_options,
            key="api_monthly_profit_readiness_filter",
        )
        if profit_readiness_options
        else []
    )
    provisional_action_filter = (
        st.multiselect(
            "provisional_action filter",
            provisional_action_options,
            default=provisional_action_options,
            key="api_monthly_provisional_action_filter",
        )
        if provisional_action_options
        else []
    )
    decision_confidence_filter = (
        st.multiselect(
            "decision_confidence filter",
            decision_confidence_options,
            default=decision_confidence_options,
            key="api_monthly_decision_confidence_filter",
        )
        if decision_confidence_options
        else []
    )

    tab_return_event, tab_sales_cohort, tab_diagnostics = st.tabs([
        "Return Event Intelligence",
        "Sales Cohort Return Rate",
        "Completeness Diagnostics",
    ])

    with tab_return_event:
        _render_return_event_intelligence(run_summary, return_event_summary_frame, return_event_detail_frame)

    with tab_sales_cohort:
        _render_sales_cohort_return_rate(run_summary, sales_cohort_summary_frame, sales_cohort_orders_frame)
        st.subheader("Legacy Combined Summary")
        filtered_summary_frame = summary_frame.copy()
        if cogs_status_filter and "cogs_status" in filtered_summary_frame.columns:
            filtered_summary_frame = filtered_summary_frame[filtered_summary_frame["cogs_status"].fillna("").astype(str).isin(cogs_status_filter)]
        if profit_readiness_filter and "profit_readiness" in filtered_summary_frame.columns:
            filtered_summary_frame = filtered_summary_frame[filtered_summary_frame["profit_readiness"].fillna("").astype(str).isin(profit_readiness_filter)]
        if provisional_action_filter and "provisional_action" in filtered_summary_frame.columns:
            filtered_summary_frame = filtered_summary_frame[filtered_summary_frame["provisional_action"].fillna("").astype(str).isin(provisional_action_filter)]
        if decision_confidence_filter and "decision_confidence" in filtered_summary_frame.columns:
            filtered_summary_frame = filtered_summary_frame[filtered_summary_frame["decision_confidence"].fillna("").astype(str).isin(decision_confidence_filter)]
        if filtered_summary_frame.empty:
            st.info("No combined summary rows are available.")
        else:
            display_columns = [
                "view_type",
                "fsn",
                "sku",
                "product_title",
                "ordered_qty",
                "customer_return_rate",
                "courier_return_rate",
                "cogs",
                "estimated_unit_cost",
                "gross_selling_price",
                "estimated_gross_margin",
                "estimated_gross_margin_pct",
                "cogs_status",
                "profit_readiness",
                "provisional_action",
                "decision_confidence",
                "total_return_rate",
                "denominator_status",
                "suggested_action",
                "action_reason",
            ]
            existing_columns = [column for column in display_columns if column in filtered_summary_frame.columns]
            st.dataframe(
                _display_monthly_rate_frame(
                    _prepare_display_frame(filtered_summary_frame[existing_columns], string_columns=existing_columns)
                ),
                use_container_width=True,
            )

    with tab_diagnostics:
        _render_monthly_sync_diagnostics(run_summary)
        st.subheader("COGS File Coverage")
        st.json(
            {
                "monthly_summary_with_cogs": _bool_text((cogs_flags or {}).get(MONTHLY_SUMMARY_WITH_COGS_FILENAME_ALIAS)),
                "cogs_join_summary": _bool_text((cogs_flags or {}).get(COGS_JOIN_SUMMARY_JSON_FILENAME)),
            }
        )
        if run_summary and run_summary.get("semantic_warning"):
            st.warning(_safe_text(run_summary.get("semantic_warning")))
        st.subheader("File Coverage")
        st.json(
            {
                "return_event_detail": _bool_text((monthly_flags or {}).get(RETURN_EVENT_DETAIL_FILENAME)),
                "return_event_summary": _bool_text((monthly_flags or {}).get(RETURN_EVENT_SUMMARY_FILENAME)),
                "sales_cohort_order_detail": _bool_text((monthly_flags or {}).get(SALES_COHORT_ORDER_DETAIL_FILENAME)),
                "sales_cohort_summary": _bool_text((monthly_flags or {}).get(SALES_COHORT_SUMMARY_FILENAME)),
                "combined_summary": _bool_text((monthly_flags or {}).get(MONTHLY_SUMMARY_FILENAME)),
                "combined_summary_with_cogs": _bool_text((cogs_flags or {}).get(MONTHLY_SUMMARY_WITH_COGS_FILENAME_ALIAS)),
            }
        )


def _render_missing_output_help_if_needed() -> None:
    loaded_flags = _load_required_outputs()
    if not all(loaded_flags.values()):
        _show_return_intelligence_help()


def _render_status_cards(
    safe_to_build_pnl: bool,
    reports_status: str,
    return_intelligence_status: str,
    populated_rate_rows: int,
    return_summary_rows: int,
    missing_denominator_rows: int,
    comments_found_count: int | None,
) -> None:
    coverage_text = f"{populated_rate_rows}/{return_summary_rows}" if return_summary_rows else "0/0"
    coverage_percent = f"{(populated_rate_rows / return_summary_rows):.1%}" if return_summary_rows else "n/a"
    status_cols = st.columns(6)
    status_cols[0].metric("safe_to_build_pnl", str(bool(safe_to_build_pnl)).lower())
    status_cols[1].metric("Reports API", reports_status)
    status_cols[2].metric("Return Intelligence", return_intelligence_status)
    status_cols[3].metric("Return % coverage", coverage_text)
    status_cols[4].metric("Missing denominator rows", missing_denominator_rows)
    status_cols[5].metric("Comments found", comments_found_count if comments_found_count is not None else "n/a")
    st.caption(f"Coverage: {coverage_percent}")


def _render_return_intelligence_drilldown(
    detail_frame: pd.DataFrame,
    summary_frame: pd.DataFrame,
    denominator_frame: pd.DataFrame,
    return_rate_frame: pd.DataFrame,
    missing_denominator_frame: pd.DataFrame,
    summary_json: dict[str, Any] | None,
    overlap_json: dict[str, Any] | None,
    return_rate_json: dict[str, Any] | None,
    order_search_diagnostic: dict[str, Any] | None,
    sku_targeted_diagnostic: dict[str, Any] | None,
) -> None:
    denominator_status = (
        _safe_text((return_rate_json or {}).get("denominator_status"))
        or _safe_text((summary_json or {}).get("denominator_status"))
        or "MISSING_DENOMINATOR"
    )
    return_summary_rows = _safe_int((overlap_json or return_rate_json or {}).get("return_summary_rows")) or len(return_rate_frame)
    populated_rate_rows = _safe_int((overlap_json or return_rate_json or {}).get("populated_rate_rows"))
    missing_denominator_rows = _safe_int((overlap_json or return_rate_json or {}).get("missing_denominator_return_rows")) or len(missing_denominator_frame)
    comments_found_count = (summary_json or {}).get("comments_found_count")
    if comments_found_count is not None:
        comments_found_count = _safe_int(comments_found_count)

    reports_status = "blocked/unavailable"
    if return_rate_json and _safe_text(return_rate_json.get("status")):
        reports_status = "blocked/unavailable"
    return_intelligence_status = "ready" if not detail_frame.empty or not summary_frame.empty or not return_rate_frame.empty else "not ready"
    safe_to_build_pnl = False
    _render_status_cards(
        safe_to_build_pnl=safe_to_build_pnl,
        reports_status=reports_status,
        return_intelligence_status=return_intelligence_status,
        populated_rate_rows=populated_rate_rows,
        return_summary_rows=return_summary_rows,
        missing_denominator_rows=missing_denominator_rows,
        comments_found_count=comments_found_count,
    )

    st.caption(
        "Customer return rate = product/listing/QC risk. Courier return rate = logistics/RTO risk. "
        "Total return rate = operational pressure only. Return percentage is shown only when order denominator exists."
    )

    if not summary_json or not overlap_json or not return_rate_json:
        _show_return_intelligence_help()
    elif denominator_status == "MISSING_DENOMINATOR":
        st.warning("Return counts/comments are available, but return % requires matching order denominator rows.")

    st.caption(
        f"Customer return rows: {_safe_int((summary_json or {}).get('customer_return_rows'))} | "
        f"Courier return rows: {_safe_int((summary_json or {}).get('courier_return_rows'))} | "
        f"Total return rows: {_safe_int((summary_json or {}).get('total_return_rows'))}"
    )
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

    fsn_search = st.text_input("FSN search text", key="api_return_intel_fsn_search")
    sku_search = st.text_input("SKU search text", key="api_return_intel_sku_search")
    return_source_filter = st.selectbox(
        "Return source filter",
        ["all", "customer_return", "courier_return"],
        key="api_return_intel_return_source_filter",
    )
    denominator_status_filter = st.selectbox(
        "Denominator status filter",
        ["all", "READY", "MISSING_DENOMINATOR"],
        key="api_return_intel_denominator_status_filter",
    )
    risk_values: list[str] = []
    for column in ("customer_return_risk_level", "courier_return_risk_level"):
        if column in return_rate_frame.columns:
            risk_values.extend([_safe_text(value) for value in return_rate_frame[column].dropna().unique() if _safe_text(value)])
    risk_options = sorted(set(risk_values))
    selected_risks = st.multiselect(
        "Risk filter",
        risk_options,
        default=risk_options,
        key="api_return_intel_risk_filter",
    ) if risk_options else []

    if return_rate_frame.empty and detail_frame.empty and missing_denominator_frame.empty:
        _show_return_intelligence_help()
        return

    filtered_summary = _apply_summary_filters(
        return_rate_frame,
        fsn_search=fsn_search,
        sku_search=sku_search,
        return_source_filter=return_source_filter,
        denominator_status_filter=denominator_status_filter,
        risk_filter=selected_risks,
    )
    filtered_detail = _apply_detail_filters(
        detail_frame,
        fsn_search=fsn_search,
        sku_search=sku_search,
        return_source_filter=return_source_filter,
    )

    st.subheader("FSN/SKU Summary Table")
    if filtered_summary.empty:
        st.info("No summary rows match the current filters.")
    else:
        summary_columns = [
            "fsn",
            "sku",
            "product_title",
            "customer_return_count",
            "courier_return_count",
            "total_return_count",
            "order_item_count",
            "customer_return_rate",
            "courier_return_rate",
            "total_return_rate",
            "customer_return_risk_level",
            "courier_return_risk_level",
            "denominator_status",
            "top_customer_return_reason",
            "top_courier_return_reason",
            "sample_comment_available",
        ]
        existing_summary_columns = [column for column in summary_columns if column in filtered_summary.columns]
        display_summary = _display_rate_frame(
            _prepare_display_frame(
                filtered_summary[existing_summary_columns],
                string_columns=["fsn", "sku", "product_title", "denominator_status", "top_customer_return_reason", "top_courier_return_reason"],
            )
        )
        if "denominator_status" in display_summary.columns:
            display_summary.loc[display_summary["denominator_status"].fillna("").astype(str).eq("MISSING_DENOMINATOR"), "denominator_status"] = "MISSING_DENOMINATOR"
        st.dataframe(display_summary, use_container_width=True)

    st.subheader("Return Detail Table")
    if filtered_detail.empty:
        st.info("No return detail rows match the current filters.")
    else:
        detail_columns = [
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
            "join_status",
        ]
        existing_detail_columns = [column for column in detail_columns if column in filtered_detail.columns]
        display_detail = _prepare_display_frame(
            filtered_detail[existing_detail_columns],
            string_columns=[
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
                "return_status",
                "order_status",
                "shipment_status",
                "created_at",
                "modified_at",
                "join_status",
            ],
        )
        st.dataframe(display_detail, use_container_width=True)

    st.subheader("Missing Denominator Table")
    if missing_denominator_frame.empty:
        st.info("No missing denominator rows found.")
    else:
        missing_columns = [
            "fsn",
            "sku",
            "customer_return_count",
            "courier_return_count",
            "total_return_count",
            "denominator_status",
            "top_customer_return_reason",
            "top_courier_return_reason",
        ]
        existing_missing_columns = [column for column in missing_columns if column in missing_denominator_frame.columns]
        st.dataframe(
            _prepare_display_frame(
                missing_denominator_frame[existing_missing_columns],
                string_columns=["fsn", "sku", "denominator_status", "top_customer_return_reason", "top_courier_return_reason"],
            ),
            use_container_width=True,
        )

    st.caption(
        "Run helpers: "
        ".\\run_flipkart_api_return_intelligence.ps1 | "
        ".\\run_flipkart_api_order_denominator_wider.ps1 | "
        ".\\run_flipkart_api_order_denominator_sku_targeted.ps1 | "
        ".\\run_flipkart_api_return_rates.ps1"
    )


def _render_order_item_lookup() -> None:
    st.subheader("Order Item Lookup")
    sample_order_item_id = _load_order_item_lookup_sample()
    if "api_order_item_lookup_input" not in st.session_state:
        st.session_state["api_order_item_lookup_input"] = sample_order_item_id
    if sample_order_item_id:
        st.caption("Sample loaded from local return detail data. Live API lookup runs only after clicking the button.")
    else:
        st.info("No local sample found. Run return intelligence first.")
    order_item_id = st.text_input("order_item_id", key="api_order_item_lookup_input")
    lookup_clicked = st.button("Lookup read-only live status", type="primary")

    if lookup_clicked:
        order_item_id = _safe_text(order_item_id)
        if not order_item_id:
            st.warning("Enter an order_item_id before looking up live status.")
        else:
            try:
                st.session_state["api_order_item_lookup_result"] = {
                    "order_item_id": order_item_id,
                    "result": lookup_order_item(order_item_id),
                }
            except Exception as exc:  # pragma: no cover - defensive read-only guard
                st.session_state["api_order_item_lookup_result"] = {
                    "order_item_id": order_item_id,
                    "result": {
                        "status": "ERROR",
                        "http_status": None,
                        "message": f"Lookup failed: {exc.__class__.__name__}",
                        "fields": {},
                    },
                }

    lookup_state = st.session_state.get("api_order_item_lookup_result") or {}
    if _safe_text(lookup_state.get("order_item_id")):
        result = lookup_state.get("result") or {}
        fields = result.get("fields") or {}
        lookup_summary = pd.DataFrame(
            [
                {
                    "status": _safe_text(result.get("status")),
                    "http_status": _safe_text(result.get("http_status")),
                    "message": _safe_text(result.get("message")),
                    "return_id": _safe_text(result.get("return_id")),
                    "order_item_id": _safe_text(fields.get("order_item_id") or lookup_state.get("order_item_id")),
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
            ]
        )
        st.dataframe(lookup_summary, use_container_width=True, hide_index=True)

        local_detail = _find_order_lookup_detail(_safe_text(lookup_state.get("order_item_id")))
        st.subheader("Local Return Detail Match")
        if local_detail.empty:
            st.info("No local return detail row found for this order_item_id.")
        else:
            local_columns = [
                "return_source",
                "return_id",
                "order_item_id",
                "return_reason",
                "return_sub_reason",
                "comments",
                "return_status",
                "created_at",
                "modified_at",
            ]
            existing_local_columns = [column for column in local_columns if column in local_detail.columns]
            st.dataframe(
                _prepare_display_frame(
                    local_detail[existing_local_columns],
                    string_columns=[
                        "return_source",
                        "return_id",
                        "order_item_id",
                        "return_reason",
                        "return_sub_reason",
                        "comments",
                        "return_status",
                        "created_at",
                        "modified_at",
                    ],
                ),
                use_container_width=True,
            )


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
        _render_missing_output_help_if_needed()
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

    elif page == "API Return Intelligence Drilldown":
        _render_missing_output_help_if_needed()
        st.subheader("API Return Intelligence Drilldown")
        _render_return_intelligence_drilldown(
            detail_frame=detail_frame,
            summary_frame=summary_frame,
            denominator_frame=denominator_frame,
            return_rate_frame=return_rate_frame,
            missing_denominator_frame=missing_denominator_frame,
            summary_json=summary_json,
            overlap_json=overlap_json,
            return_rate_json=return_rate_json,
            order_search_diagnostic=order_search_diagnostic,
            sku_targeted_diagnostic=sku_targeted_diagnostic,
        )

    elif page == "API Monthly Control Tower":
        _render_monthly_control_tower()

    elif page == "Order Item Lookup":
        _render_missing_output_help_if_needed()
        _render_order_item_lookup()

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
