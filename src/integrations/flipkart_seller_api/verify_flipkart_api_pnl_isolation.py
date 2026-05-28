"""Isolation checks for the new Flipkart API P&L skeleton."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

from .config import OLD_MASTER_SKU_DATABASE_ID, REPO_ROOT, load_config
from .db import init_db, list_tables


NEW_PATHS = [
    "src/integrations/flipkart_seller_api",
    "src/apps/flipkart_api_pnl_app.py",
    "data/api_cache/flipkart_api_pnl",
    "data/output/flipkart_api_pnl",
    "data/logs/flipkart_api_pnl",
]
PROTECTED_PREFIXES = ["src/dashboard/", "src/marketplaces/flipkart/"]
SECRET_PATTERN = re.compile(r"(?i)(flipkart.*secret|client_secret|access_token)\s*[:=]\s*['\"]?([A-Za-z0-9_\-]{12,})")
WRITE_ACTION_WORDS = ["dispatch", "cancel", "manifest", "update_inventory", "update_price", "return_action"]


def git_short_status() -> list[str]:
    completed = subprocess.run(["git", "status", "--short"], cwd=REPO_ROOT, capture_output=True, text=True, check=False)
    return completed.stdout.splitlines() if completed.returncode == 0 else []


def is_gitignored(path: str) -> bool:
    completed = subprocess.run(["git", "check-ignore", "-q", path], cwd=REPO_ROOT, check=False)
    return completed.returncode == 0


def run_checks() -> dict[str, Any]:
    config = load_config()
    checks: dict[str, Any] = {}
    warnings: list[str] = []

    checks["new_app_exists"] = (REPO_ROOT / "src/apps/flipkart_api_pnl_app.py").exists()
    checks["db_path_isolated"] = "data\\api_cache\\flipkart_api_pnl" in str(config.db_path) or "data/api_cache/flipkart_api_pnl" in str(config.db_path)
    checks["output_path_isolated"] = (REPO_ROOT / "data/output/flipkart_api_pnl").exists()
    checks["logs_path_isolated"] = (REPO_ROOT / "data/logs/flipkart_api_pnl").exists()
    checks["old_sheet_not_used"] = config.spreadsheet_id != OLD_MASTER_SKU_DATABASE_ID
    checks["credentials_env_gitignored"] = is_gitignored("credentials/flipkart_api.env")
    checks["credentials_env_not_tracked"] = _git_tracked("credentials/flipkart_api.env") is False
    checks["capability_audit_helper_exists"] = (REPO_ROOT / "run_flipkart_api_capability_audit.ps1").exists()
    checks["reports_helper_exists"] = (REPO_ROOT / "run_flipkart_api_reports_access_test.ps1").exists()
    checks["token_diagnostic_helper_exists"] = (REPO_ROOT / "run_flipkart_api_token_diagnostic.ps1").exists()
    checks["streamlit_secrets_gitignored"] = is_gitignored(".streamlit/secrets.toml")
    checks["sqlite_schema_initializes"] = init_db().get("status") == "READY" and bool(list_tables())
    checks["no_write_action_functions_enabled"] = not _write_action_functions_found()
    checks["no_real_client_secret_found"] = not _secret_values_found()
    checks["capability_audit_output_redacted"] = _audit_output_is_redacted()
    checks["dashboard_files_not_required_by_api_app"] = not _dashboard_files_required_by_api_app()

    status_lines = git_short_status()
    touched_protected = [line for line in status_lines if any(line[3:].replace("\\", "/").startswith(prefix) for prefix in PROTECTED_PREFIXES)]
    checks["protected_files_modified_before_or_during_run"] = touched_protected
    checks["current_streamlit_app_modified_if_possible"] = True if not touched_protected else any("src/dashboard/flipkart_streamlit_app.py" in line.replace("\\", "/") for line in touched_protected)
    checks["current_marketplace_pipeline_modified_if_possible"] = True if not touched_protected else any("src/marketplaces/flipkart/" in line.replace("\\", "/") for line in touched_protected)
    if touched_protected:
        warnings.append("Protected dashboard/report files are already modified in the working tree; this verifier cannot attribute those edits.")

    failed = [name for name, value in checks.items() if value is False]
    status = "FAIL" if failed else "PASS_WITH_WARNINGS" if warnings else "PASS"
    return {
        "status": status,
        "checks": checks,
        "warnings": warnings,
        "safe_to_commit": status in {"PASS", "PASS_WITH_WARNINGS"} and not failed,
    }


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


def _git_tracked(path: str) -> bool:
    completed = subprocess.run(["git", "ls-files", "--error-unmatch", path], cwd=REPO_ROOT, capture_output=True, text=True, check=False)
    return completed.returncode == 0


def _audit_output_is_redacted() -> bool:
    path = REPO_ROOT / "data/output/flipkart_api_pnl/flipkart_api_capability_audit.json"
    if not path.exists():
        return True
    text = path.read_text(encoding="utf-8", errors="ignore")
    lowered = text.lower()
    return "client_secret" not in lowered and "access_token" not in lowered


def _dashboard_files_required_by_api_app() -> bool:
    api_app = REPO_ROOT / "src/apps/flipkart_api_pnl_app.py"
    root = REPO_ROOT / "src/integrations/flipkart_seller_api"
    paths = [api_app, *[path for path in root.rglob("*.py") if path.name != "verify_flipkart_api_pnl_isolation.py"]]
    dashboard_markers = ("src.dashboard", "dashboard/flipkart_streamlit_app.py")
    for file_path in paths:
        text = file_path.read_text(encoding="utf-8", errors="ignore")
        if any(marker in text for marker in dashboard_markers):
            return True
    return False


def _write_action_functions_found() -> bool:
    root = REPO_ROOT / "src/integrations/flipkart_seller_api"
    for file_path in root.rglob("*.py"):
        text = file_path.read_text(encoding="utf-8", errors="ignore").lower()
        for word in WRITE_ACTION_WORDS:
            if f"def {word}" in text:
                return True
    return False


def main() -> int:
    report = run_checks()
    print(json.dumps(report, indent=2))
    return 0 if report["status"] in {"PASS", "PASS_WITH_WARNINGS"} else 1


if __name__ == "__main__":
    sys.exit(main())
