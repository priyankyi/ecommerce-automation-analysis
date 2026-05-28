"""Configuration for the isolated Flipkart Seller API P&L app."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[3]
OLD_MASTER_SKU_DATABASE_ID = "1E9xtLqrMtaio5O0jA0ypx6fsAV2ufKb121G3q8qB_Cg"
DEFAULT_BASE_URL = "https://api.flipkart.net"
DEFAULT_DB_PATH = "data/api_cache/flipkart_api_pnl/flipkart_api_pnl.sqlite"
DEFAULT_OUTPUT_DIR = "data/output/flipkart_api_pnl"
DEFAULT_LOG_DIR = "data/logs/flipkart_api_pnl"


def _streamlit_secret(name: str) -> str | None:
    try:
        import streamlit as st  # type: ignore

        value = st.secrets.get(name)
    except Exception:
        return None
    return str(value) if value not in (None, "") else None


def _get(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name) or _streamlit_secret(name) or default
    return str(value).strip() if value not in (None, "") else None


def _int(name: str, default: int) -> int:
    raw = _get(name, str(default))
    try:
        return max(1, int(str(raw)))
    except (TypeError, ValueError):
        return default


def _float(name: str, default: float) -> float:
    raw = _get(name, str(default))
    try:
        return max(0.0, float(str(raw)))
    except (TypeError, ValueError):
        return default


def resolve_repo_path(path_value: str) -> Path:
    path = Path(path_value)
    return path if path.is_absolute() else REPO_ROOT / path


def mask_value(value: str | None, visible: int = 4) -> str:
    if not value:
        return ""
    if len(value) <= visible:
        return "*" * len(value)
    return f"{value[:visible]}...{value[-2:]}"


@dataclass(frozen=True)
class FlipkartApiConfig:
    client_id: str | None
    client_secret: str | None
    base_url: str
    db_path: Path
    output_dir: Path
    log_dir: Path
    spreadsheet_id: str | None
    app_password: str | None
    max_requests_per_run: int
    request_sleep_seconds: float

    @property
    def credentials_ready(self) -> bool:
        return bool(self.client_id and self.client_secret)

    def validate(self) -> dict[str, Any]:
        if self.spreadsheet_id and self.spreadsheet_id == OLD_MASTER_SKU_DATABASE_ID:
            return {
                "status": "CONFIG_ERROR",
                "message": "FLIPKART_API_PNL_SPREADSHEET_ID must not point to the existing MASTER_SKU_DATABASE spreadsheet.",
            }
        return {"status": "READY", "message": "Config loaded."}

    def public_summary(self) -> dict[str, Any]:
        validation = self.validate()
        return {
            "status": validation["status"],
            "client_id_present": bool(self.client_id),
            "client_id_masked": mask_value(self.client_id),
            "client_secret_present": bool(self.client_secret),
            "base_url": self.base_url,
            "db_path": str(self.db_path.relative_to(REPO_ROOT) if self.db_path.is_relative_to(REPO_ROOT) else self.db_path),
            "spreadsheet_id_present": bool(self.spreadsheet_id),
            "max_requests_per_run": self.max_requests_per_run,
            "request_sleep_seconds": self.request_sleep_seconds,
            "message": validation["message"],
        }


def load_config() -> FlipkartApiConfig:
    return FlipkartApiConfig(
        client_id=_get("FLIPKART_API_CLIENT_ID"),
        client_secret=_get("FLIPKART_API_CLIENT_SECRET"),
        base_url=(_get("FLIPKART_API_BASE_URL", DEFAULT_BASE_URL) or DEFAULT_BASE_URL).rstrip("/"),
        db_path=resolve_repo_path(_get("FLIPKART_API_PNL_DB_PATH", DEFAULT_DB_PATH) or DEFAULT_DB_PATH),
        output_dir=resolve_repo_path(DEFAULT_OUTPUT_DIR),
        log_dir=resolve_repo_path(DEFAULT_LOG_DIR),
        spreadsheet_id=_get("FLIPKART_API_PNL_SPREADSHEET_ID"),
        app_password=_get("FLIPKART_API_PNL_APP_PASSWORD"),
        max_requests_per_run=_int("FLIPKART_API_PNL_MAX_REQUESTS_PER_RUN", 25),
        request_sleep_seconds=_float("FLIPKART_API_PNL_REQUEST_SLEEP_SECONDS", 1.0),
    )

