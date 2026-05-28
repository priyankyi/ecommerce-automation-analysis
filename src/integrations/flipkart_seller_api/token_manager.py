"""Token manager for Flipkart seller self-access credentials."""

from __future__ import annotations

import base64
import json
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


def get_access_token() -> dict[str, Any]:
    config = load_config()
    validation = config.validate()
    if validation["status"] != "READY":
        return {
            "status": "ERROR",
            "token_present": False,
            "client_id_present": bool(config.client_id),
            "client_secret_present": bool(config.client_secret),
            "http_status": None,
            "error_type": validation["status"],
            "message": validation["message"],
        }
    if not config.credentials_ready:
        return {
            "status": "NEEDS_CREDENTIALS",
            "token_present": False,
            "client_id_present": bool(config.client_id),
            "client_secret_present": bool(config.client_secret),
            "http_status": None,
            "error_type": "MISSING_CREDENTIALS",
            "message": "Set FLIPKART_API_CLIENT_ID and FLIPKART_API_CLIENT_SECRET after rotating the exposed secret.",
        }
    if _TOKEN_CACHE.get("access_token"):
        return {
            "status": "READY",
            "token_present": True,
            "client_id_present": True,
            "client_secret_present": True,
            "http_status": 200,
            "error_type": None,
            "message": "Token available from in-memory cache.",
            "access_token": _TOKEN_CACHE["access_token"],
        }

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
                return {
                    "status": "AUTH_FAILED",
                    "token_present": False,
                    "client_id_present": True,
                    "client_secret_present": True,
                    "http_status": response.status,
                    "error_type": "TOKEN_MISSING",
                    "message": "Token response did not include an access token.",
                }
            _TOKEN_CACHE["access_token"] = token
            _TOKEN_CACHE["metadata"] = {key: data.get(key) for key in ("token_type", "expires_in", "scope")}
            return {
                "status": "READY",
                "token_present": True,
                "client_id_present": True,
                "client_secret_present": True,
                "http_status": response.status,
                "error_type": None,
                "message": "Token generated.",
                "access_token": token,
            }
    except urllib.error.HTTPError as exc:
        return {
            "status": "AUTH_FAILED",
            "token_present": False,
            "client_id_present": True,
            "client_secret_present": True,
            "http_status": exc.code,
            "error_type": "HTTP_ERROR",
            "message": f"Token request failed with HTTP {exc.code}.",
        }
    except Exception as exc:
        return {
            "status": "ERROR",
            "token_present": False,
            "client_id_present": True,
            "client_secret_present": True,
            "http_status": None,
            "error_type": exc.__class__.__name__,
            "message": str(exc),
        }


def token_health_check() -> dict[str, Any]:
    result = get_access_token()
    return {key: value for key, value in result.items() if key != "access_token"}


if __name__ == "__main__":
    print(json.dumps(token_health_check(), indent=2))

