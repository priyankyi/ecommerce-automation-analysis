"""Token manager for Flipkart seller self-access credentials."""

from __future__ import annotations

import base64
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from .config import load_config, mask_value


_TOKEN_CACHE: dict[str, Any] = {}


def mask_secret(value: str | None) -> str:
    return mask_value(value)


def _token_url() -> str:
    config = load_config()
    query = urllib.parse.urlencode({"grant_type": "client_credentials"})
    return f"{config.base_url}/oauth-service/oauth/token?{query}"


def get_cached_access_token() -> str | None:
    token = _TOKEN_CACHE.get("access_token")
    return str(token) if token else None


def _expires_at_from_response(data: dict[str, Any]) -> str | None:
    expires_in = data.get("expires_in")
    try:
        seconds = int(expires_in)
    except (TypeError, ValueError):
        return None
    if seconds <= 0:
        return None
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + seconds))


def _clean_result(status: str, *, token_present: bool, http_status: int | None, message: str, error_type: str | None = None, expires_at: str | None = None) -> dict[str, Any]:
    result: dict[str, Any] = {
        "status": status,
        "token_present": token_present,
        "http_status": http_status,
        "error_type": error_type,
        "message": message[:160],
    }
    if expires_at:
        result["expires_at"] = expires_at
    return result


def get_access_token() -> dict[str, Any]:
    config = load_config()
    validation = config.validate()
    if validation["status"] != "READY":
        status = validation["status"] if validation["status"] in {"NEEDS_CREDENTIALS", "CONFIG_ERROR"} else "ERROR"
        return _clean_result(status, token_present=False, http_status=None, error_type=validation["status"], message=validation["message"])
    if not config.credentials_ready:
        return _clean_result("NEEDS_CREDENTIALS", token_present=False, http_status=None, error_type="MISSING_CREDENTIALS", message="Set FLIPKART_API_CLIENT_ID and FLIPKART_API_CLIENT_SECRET in credentials/flipkart_api.env.")
    cached_token = get_cached_access_token()
    cached_expires_at = _TOKEN_CACHE.get("expires_at")
    if cached_token:
        return _clean_result("READY", token_present=True, http_status=200, error_type=None, message="Token available from in-memory cache.", expires_at=str(cached_expires_at) if cached_expires_at else None)

    credentials = f"{config.client_id}:{config.client_secret}".encode("utf-8")
    headers = {
        "Authorization": f"Basic {base64.b64encode(credentials).decode('ascii')}",
        "Accept": "application/json",
    }
    request = urllib.request.Request(_token_url(), method="POST", headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            body = response.read().decode("utf-8", errors="replace")
            data = json.loads(body) if body else {}
            token = data.get("access_token")
            if not token:
                return _clean_result("AUTH_FAILED", token_present=False, http_status=response.status, error_type="TOKEN_MISSING", message="Token response did not include an access token.")
            _TOKEN_CACHE["access_token"] = token
            _TOKEN_CACHE["expires_at"] = _expires_at_from_response(data)
            return _clean_result("READY", token_present=True, http_status=response.status, error_type=None, message="Token generated.", expires_at=_TOKEN_CACHE.get("expires_at"))
    except urllib.error.HTTPError as exc:
        return _clean_result("AUTH_FAILED", token_present=False, http_status=exc.code, error_type="HTTP_ERROR", message=f"Token request failed with HTTP {exc.code}.")
    except urllib.error.URLError as exc:
        return _clean_result("ERROR", token_present=False, http_status=None, error_type=exc.__class__.__name__, message=str(exc.reason or exc))
    except Exception as exc:
        return _clean_result("ERROR", token_present=False, http_status=None, error_type=exc.__class__.__name__, message=str(exc))


def token_health_check() -> dict[str, Any]:
    return get_access_token()


if __name__ == "__main__":
    print(json.dumps(token_health_check(), indent=2))
