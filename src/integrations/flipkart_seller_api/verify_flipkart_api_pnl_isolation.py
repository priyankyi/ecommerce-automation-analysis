"""Static isolation checks for the Flipkart API P&L app."""

from __future__ import annotations

import ast
import json
import re
import sys
from pathlib import Path
from typing import Any

from .config import REPO_ROOT


SECRET_PATTERN = re.compile(r"(?i)(flipkart.*secret|client_secret|access_token)\s*[:=]\s*['\"]?([A-Za-z0-9_\-]{12,})")
WRITE_ACTION_WORDS = ["dispatch", "cancel", "manifest", "update_inventory", "update_price", "return_action"]


def run_checks() -> dict[str, Any]:
    checks: dict[str, Any] = {}

    config_text = _read_text(REPO_ROOT / "src/integrations/flipkart_seller_api/config.py")
    app_text = _read_text(REPO_ROOT / "src/apps/flipkart_api_pnl_app.py")
    integration_root = REPO_ROOT / "src/integrations/flipkart_seller_api"

    checks["new_app_exists"] = (REPO_ROOT / "src/apps/flipkart_api_pnl_app.py").exists()
    checks["db_path_isolated"] = "data/api_cache/flipkart_api_pnl" in config_text
    checks["output_path_isolated"] = "data/output/flipkart_api_pnl" in config_text
    checks["logs_path_isolated"] = "data/logs/flipkart_api_pnl" in config_text
    checks["old_sheet_not_used"] = "OLD_MASTER_SKU_DATABASE_ID" not in app_text
    checks["capability_audit_helper_exists"] = (REPO_ROOT / "run_flipkart_api_capability_audit.ps1").exists()
    checks["reports_helper_exists"] = (REPO_ROOT / "run_flipkart_api_reports_access_test.ps1").exists()
    checks["return_join_probe_helper_exists"] = (REPO_ROOT / "run_flipkart_api_return_join_probe.ps1").exists()
    checks["return_intelligence_helper_exists"] = (REPO_ROOT / "run_flipkart_api_return_intelligence.ps1").exists()
    checks["return_intelligence_cli_exists"] = (REPO_ROOT / "src/integrations/flipkart_seller_api/build_return_intelligence.py").exists()
    checks["order_denominator_module_exists"] = (REPO_ROOT / "src/integrations/flipkart_seller_api/order_denominator.py").exists()
    checks["order_denominator_cli_exists"] = (REPO_ROOT / "src/integrations/flipkart_seller_api/build_order_denominator.py").exists()
    checks["order_search_diagnostic_exists"] = (REPO_ROOT / "src/integrations/flipkart_seller_api/diagnose_order_search.py").exists()
    checks["return_rates_cli_exists"] = (REPO_ROOT / "src/integrations/flipkart_seller_api/build_return_rates.py").exists()
    checks["monthly_sync_module_exists"] = (REPO_ROOT / "src/integrations/flipkart_seller_api/monthly_sync.py").exists()
    checks["monthly_sync_cli_exists"] = (REPO_ROOT / "src/integrations/flipkart_seller_api/run_monthly_sync.py").exists()
    checks["monthly_sync_helper_exists"] = (REPO_ROOT / "run_flipkart_api_monthly_sync.ps1").exists()
    checks["monthly_sync_large_helper_exists"] = (REPO_ROOT / "run_flipkart_api_monthly_sync_large.ps1").exists()
    checks["cogs_join_module_exists"] = (REPO_ROOT / "src/integrations/flipkart_seller_api/cogs_join.py").exists()
    checks["cogs_join_cli_exists"] = (REPO_ROOT / "src/integrations/flipkart_seller_api/join_cogs.py").exists()
    checks["cogs_join_helper_exists"] = (REPO_ROOT / "run_flipkart_api_cogs_join.ps1").exists()
    checks["missing_cogs_export_module_exists"] = (REPO_ROOT / "src/integrations/flipkart_seller_api/export_missing_cogs.py").exists()
    checks["missing_cogs_export_helper_exists"] = (REPO_ROOT / "run_flipkart_api_export_missing_cogs.ps1").exists()
    checks["cogs_template_exists"] = (REPO_ROOT / "data/templates/flipkart_api_cogs_template.csv").exists()
    checks["order_denominator_helper_exists"] = (REPO_ROOT / "run_flipkart_api_order_denominator.ps1").exists()
    checks["order_denominator_wider_helper_exists"] = (REPO_ROOT / "run_flipkart_api_order_denominator_wider.ps1").exists()
    checks["order_denominator_sku_targeted_helper_exists"] = (REPO_ROOT / "run_flipkart_api_order_denominator_sku_targeted.ps1").exists()
    checks["order_search_diagnostic_helper_exists"] = (REPO_ROOT / "run_flipkart_api_order_search_diagnostic.ps1").exists()
    checks["return_rates_helper_exists"] = (REPO_ROOT / "run_flipkart_api_return_rates.ps1").exists()
    checks["token_diagnostic_helper_exists"] = (REPO_ROOT / "run_flipkart_api_token_diagnostic.ps1").exists()
    checks["no_write_action_functions_enabled"] = not _write_action_functions_found(integration_root)
    checks["no_real_client_secret_found"] = not _secret_values_found()
    checks["join_cache_redacted"] = _join_cache_redacted()
    checks["monthly_sync_output_redacted"] = _monthly_sync_output_redacted()
    checks["safe_output_files_redacted"] = _safe_output_files_redacted()
    checks["monthly_sync_does_not_call_reports_api"] = _monthly_sync_does_not_call_reports_api()
    checks["dashboard_files_not_required_by_api_app"] = not _dashboard_files_required_by_api_app(app_text, integration_root)
    checks["streamlit_app_imports_isolated"] = _streamlit_app_imports_isolated(app_text)
    checks["order_item_lookup_is_read_only"] = _order_item_lookup_is_read_only(app_text)
    checks["monthly_sync_is_read_only"] = _monthly_sync_is_read_only()
    checks["cogs_join_is_read_only"] = _cogs_join_is_read_only()
    checks["cogs_join_does_not_call_reports_api"] = _cogs_join_does_not_call_reports_api()
    checks["reports_api_not_called"] = _reports_api_not_called()
    checks["write_endpoints_disabled"] = _write_endpoints_disabled()
    checks["missing_cogs_output_redacted"] = _missing_cogs_output_redacted()

    failed = [name for name, value in checks.items() if value is False]
    status = "FAIL" if failed else "PASS"
    return {
        "status": status,
        "checks": checks,
        "warnings": [],
        "safe_to_commit": not failed,
    }


def _read_text(path: Path) -> str:
    if not path.exists():
        return ""
    return path.read_text(encoding="utf-8", errors="ignore")


def _secret_values_found() -> bool:
    for path in [REPO_ROOT / "docs", REPO_ROOT / "credentials/flipkart_api.env.example"]:
        files = [path] if path.is_file() else list(path.rglob("*")) if path.exists() else []
        for file_path in files:
            if file_path.is_file() and file_path.suffix.lower() in {".py", ".md", ".example", ".txt", ".ps1"}:
                text = file_path.read_text(encoding="utf-8", errors="ignore")
                for match in SECRET_PATTERN.finditer(text):
                    value = match.group(2)
                    if not value.upper().startswith(("YOUR_", "PLACEHOLDER", "ROTATE_")):
                        return True
    return False


def _safe_output_files_redacted() -> bool:
    output_dir = REPO_ROOT / "data/output/flipkart_api_pnl"
    if not output_dir.exists():
        return True
    safe_files = [
        output_dir / "flipkart_api_capability_audit.json",
        output_dir / "flipkart_return_payload_schema.json",
        output_dir / "api_return_sample_summary.csv",
        output_dir / "api_return_order_item_join_sample.csv",
        output_dir / "api_return_sample_summary.json",
        output_dir / "api_return_intelligence_detail.csv",
        output_dir / "api_return_intelligence_summary.csv",
        output_dir / "api_return_intelligence_summary.json",
        output_dir / "api_order_denominator_detail.csv",
        output_dir / "api_order_denominator_summary.csv",
        output_dir / "api_order_denominator_summary.json",
        output_dir / "api_order_search_diagnostic.csv",
        output_dir / "api_order_search_diagnostic.json",
        output_dir / "api_sku_targeted_denominator_diagnostic.csv",
        output_dir / "api_sku_targeted_denominator_diagnostic.json",
        output_dir / "api_return_rate_summary.csv",
        output_dir / "api_return_rate_summary.json",
        output_dir / "api_return_rate_overlap_diagnostic.json",
        output_dir / "api_return_rate_missing_denominator.csv",
        output_dir / "api_monthly_orders_detail.csv",
        output_dir / "api_monthly_returns_detail.csv",
        output_dir / "api_return_event_detail.csv",
        output_dir / "api_return_event_fsn_sku_summary.csv",
        output_dir / "api_sales_cohort_order_detail.csv",
        output_dir / "api_sales_cohort_fsn_sku_summary.csv",
        output_dir / "api_monthly_fsn_sku_summary.csv",
        output_dir / "api_monthly_fsn_sku_summary.json",
        output_dir / "api_monthly_sync_run_summary.json",
        output_dir / "api_monthly_fsn_sku_summary_with_cogs.csv",
        output_dir / "api_cogs_join_summary.json",
        output_dir / "api_missing_cogs_input_template.csv",
        output_dir / "api_missing_cogs_summary.json",
        output_dir / "api_order_item_join_cache.csv",
    ]
    for path in safe_files:
        if not path.exists():
            continue
        text = path.read_text(encoding="utf-8", errors="ignore").lower()
        if any(secret in text for secret in ("client_secret", "access_token", "authorization")):
            return False
    return True


def _monthly_sync_output_redacted() -> bool:
    output_dir = REPO_ROOT / "data/output/flipkart_api_pnl"
    if not output_dir.exists():
        return True
    for filename in (
        "api_monthly_orders_detail.csv",
        "api_monthly_returns_detail.csv",
        "api_return_event_detail.csv",
        "api_return_event_fsn_sku_summary.csv",
        "api_sales_cohort_order_detail.csv",
        "api_sales_cohort_fsn_sku_summary.csv",
        "api_monthly_fsn_sku_summary.csv",
        "api_monthly_fsn_sku_summary.json",
        "api_monthly_sync_run_summary.json",
        "api_order_item_join_cache.csv",
    ):
        path = output_dir / filename
        if not path.exists():
            continue
        text = path.read_text(encoding="utf-8", errors="ignore").lower()
        if any(secret in text for secret in ("client_secret", "access_token", "authorization")):
            return False
    return True


def _join_cache_redacted() -> bool:
    path = REPO_ROOT / "data/output/flipkart_api_pnl/api_order_item_join_cache.csv"
    if not path.exists():
        return True
    text = path.read_text(encoding="utf-8", errors="ignore").lower()
    return not any(secret in text for secret in ("client_secret", "access_token", "authorization"))


def _dashboard_files_required_by_api_app(app_text: str, integration_root: Path) -> bool:
    dashboard_markers = ("src.dashboard", "dashboard/flipkart_streamlit_app.py")
    if any(marker in app_text for marker in dashboard_markers):
        return True
    for file_path in integration_root.rglob("*.py"):
        if file_path.name == "verify_flipkart_api_pnl_isolation.py":
            continue
        text = _read_text(file_path)
        if any(marker in text for marker in dashboard_markers):
            return True
    return False


def _streamlit_app_imports_isolated(app_text: str) -> bool:
    try:
        tree = ast.parse(app_text)
    except Exception:
        return False

    allowed_prefixes = (
        "__future__",
        "csv",
        "json",
        "pathlib",
        "typing",
        "pandas",
        "streamlit",
        "src.integrations.flipkart_seller_api",
    )
    forbidden_prefixes = (
        "src.dashboard",
        "src.marketplaces",
        "src.marketplaces.flipkart",
    )
    imported_modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported_modules.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported_modules.add(node.module)

    if not imported_modules:
        return False
    if any(module.startswith(forbidden_prefixes) for module in imported_modules):
        return False
    return all(module.startswith(allowed_prefixes) for module in imported_modules)


def _order_item_lookup_is_read_only(app_text: str) -> bool:
    text = app_text.lower()
    if "lookup_order_item(" not in text:
        return False
    if any(word in text for word in ("lookup_order(", "lookup_shipment(", "update_price", "update_inventory", "return_action", "dispatch", "manifest")):
        return False
    return True


def _monthly_sync_does_not_call_reports_api() -> bool:
    monthly_sync_text = _read_text(REPO_ROOT / "src/integrations/flipkart_seller_api/monthly_sync.py").lower()
    if not monthly_sync_text:
        return False
    forbidden_markers = ("/sellers/v2/reports", "/reports/", "fetch_report", "profit_loss_report", "settlement_report")
    return not any(marker in monthly_sync_text for marker in forbidden_markers)


def _monthly_sync_is_read_only() -> bool:
    monthly_sync_text = _read_text(REPO_ROOT / "src/integrations/flipkart_seller_api/monthly_sync.py").lower()
    if not monthly_sync_text:
        return False
    forbidden_markers = ("/dispatch", "/manifest", "/cancel", "update_inventory", "update_price", "return_action")
    return not any(marker in monthly_sync_text for marker in forbidden_markers)


def _cogs_join_does_not_call_reports_api() -> bool:
    cogs_join_text = _read_text(REPO_ROOT / "src/integrations/flipkart_seller_api/cogs_join.py").lower()
    if not cogs_join_text:
        return False
    forbidden_markers = ("/sellers/v2/reports", "/reports/", "fetch_report", "profit_loss_report", "settlement_report", "trigger_report", "download_report")
    return not any(marker in cogs_join_text for marker in forbidden_markers)


def _cogs_join_is_read_only() -> bool:
    cogs_join_text = _read_text(REPO_ROOT / "src/integrations/flipkart_seller_api/cogs_join.py").lower()
    if not cogs_join_text:
        return False
    forbidden_markers = ("/dispatch", "/manifest", "/cancel", "update_inventory", "update_price", "return_action")
    return not any(marker in cogs_join_text for marker in forbidden_markers)


def _reports_api_not_called() -> bool:
    forbidden_markers = ("/sellers/v2/reports", "/reports/", "fetch_report", "profit_loss_report", "settlement_report", "trigger_report", "download_report")
    for path in (
        REPO_ROOT / "src/integrations/flipkart_seller_api/monthly_sync.py",
        REPO_ROOT / "src/integrations/flipkart_seller_api/cogs_join.py",
        REPO_ROOT / "src/integrations/flipkart_seller_api/export_missing_cogs.py",
    ):
        text = _read_text(path).lower()
        if not text:
            return False
        if any(marker in text for marker in forbidden_markers):
            return False
    return True


def _write_endpoints_disabled() -> bool:
    forbidden_markers = ("/dispatch", "/manifest", "/cancel", "update_inventory", "update_price", "return_action")
    client_text = _read_text(REPO_ROOT / "src/integrations/flipkart_seller_api/client.py").lower()
    if not client_text:
        return False
    return not any(marker in client_text for marker in forbidden_markers)


def _missing_cogs_output_redacted() -> bool:
    output_dir = REPO_ROOT / "data/output/flipkart_api_pnl"
    if not output_dir.exists():
        return True
    for path in (
        output_dir / "api_missing_cogs_input_template.csv",
        output_dir / "api_missing_cogs_summary.json",
    ):
        if not path.exists():
            continue
        text = path.read_text(encoding="utf-8", errors="ignore").lower()
        if any(secret in text for secret in ("client_secret", "access_token", "authorization")):
            return False
    return True


def _write_action_functions_found(integration_root: Path) -> bool:
    for file_path in integration_root.rglob("*.py"):
        text = _read_text(file_path).lower()
        for word in WRITE_ACTION_WORDS:
            if f"def {word}" in text:
                return True
    return False


def main() -> int:
    report = run_checks()
    print(json.dumps(report, indent=2))
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
