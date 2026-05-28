"""Safe token diagnostics for the isolated Flipkart Seller API app."""

from __future__ import annotations

import argparse
import base64
import json
from typing import Any

import requests
from requests.auth import HTTPBasicAuth

from .config import load_config, mask_value
from .token_manager import build_token_url


SCOPES = ["Seller_Api", "Seller_Api,Default"]
AUTH_MODES = ["requests_http_basic_auth", "manual_basic_header"]


def _safe_error(message: str) -> str:
    return message.replace("\n", " ").replace("\r", " ")[:160]


def _env_summary(config) -> dict[str, Any]:
    return {
        "credentials_env_present": config.credentials_env_path.exists(),
        "env_loaded": config.credentials_env_path.exists(),
        "client_id_present": bool(config.client_id),
        "client_id_masked": mask_value(config.client_id),
        "client_id_length": len(config.client_id or ""),
        "client_secret_present": bool(config.client_secret),
        "client_secret_masked": mask_value(config.client_secret),
        "client_secret_length": len(config.client_secret or ""),
        "base_url": config.base_url,
    }


def _probe(config, scope: str, auth_mode: str) -> dict[str, Any]:
    url = build_token_url(scope)
    headers = {"Accept": "application/json"}
    try:
        if auth_mode == "requests_http_basic_auth":
            response = requests.get(url, auth=HTTPBasicAuth(config.client_id or "", config.client_secret or ""), headers=headers, timeout=30)
        else:
            credentials = f"{config.client_id}:{config.client_secret}".encode("utf-8")
            headers = {
                **headers,
                "Authorization": f"Basic {base64.b64encode(credentials).decode('ascii')}",
            }
            response = requests.get(url, headers=headers, timeout=30)

        try:
            parsed = response.json() if response.text else {}
        except ValueError:
            parsed = {}
        if not isinstance(parsed, dict):
            parsed = {}
        response_keys = sorted(parsed.keys())
        safe_error = ""
        if response.status_code >= 400:
            safe_error = _safe_error(str(parsed.get("error_description") or parsed.get("error") or response.reason or f"HTTP {response.status_code}"))
        return {
            "scope": scope,
            "auth_mode": auth_mode,
            "token_url_exact": response.request.url == url,
            "status_code": response.status_code,
            "response_keys": response_keys,
            "safe_error": safe_error,
        }
    except requests.RequestException as exc:
        return {
            "scope": scope,
            "auth_mode": auth_mode,
            "token_url_exact": True,
            "status_code": None,
            "response_keys": [],
            "safe_error": _safe_error(f"{exc.__class__.__name__}: {exc}"),
        }


def run_diagnostics() -> dict[str, Any]:
    config = load_config()
    validation = config.validate()
    env = _env_summary(config)
    if validation["status"] != "READY":
        return {
            "status": validation["status"],
            "env": env,
            "probes": [],
            "warnings": [validation["message"]],
        }
    if not config.credentials_ready:
        return {
            "status": "NEEDS_CREDENTIALS",
            "env": env,
            "probes": [],
            "warnings": ["Missing local credentials or values in credentials/flipkart_api.env."],
        }

    probes = [_probe(config, scope, auth_mode) for scope in SCOPES for auth_mode in AUTH_MODES]
    probe_statuses = {probe["status_code"] for probe in probes}
    status = "READY" if any(code and code < 400 for code in probe_statuses if isinstance(code, int)) else "AUTH_FAILED"
    warnings = []
    if all(probe["status_code"] in {401, 403} for probe in probes if probe["status_code"] is not None):
        warnings.append("Token endpoint rejected the credentials or access path.")
    if any(probe["status_code"] is None for probe in probes):
        warnings.append("One or more probes failed before an HTTP response was returned.")

    return {
        "status": status,
        "env": env,
        "probes": probes,
        "warnings": warnings,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Safe Flipkart token diagnostics.")
    return parser.parse_args()


def main() -> int:
    print(json.dumps(run_diagnostics(), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
