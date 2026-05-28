"""Read-only Flipkart Seller API HTTP client with request logging."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from .config import load_config
from .db import init_db, log_request, utc_now
from .token_manager import get_access_token, get_cached_access_token


RETRYABLE_STATUS = {500, 503, 599}
BACKOFF_SECONDS = [5, 15, 30]


class FlipkartApiClient:
    def __init__(self) -> None:
        self.config = load_config()
        self.request_count = 0
        init_db()

    def _url(self, path: str, params: dict[str, Any] | None = None) -> str:
        if path.startswith("http://") or path.startswith("https://"):
            url = path
        else:
            url = f"{self.config.base_url}/{path.lstrip('/')}"
        if params:
            url = f"{url}?{urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})}"
        return url

    def request(
        self,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        request_type: str = "read",
    ) -> dict[str, Any]:
        method = method.upper()
        if method not in {"GET", "POST"}:
            return {"status": "ERROR", "http_status": None, "error_type": "METHOD_BLOCKED", "message": "Only GET and read-only POST probes are enabled."}
        if self.request_count >= self.config.max_requests_per_run:
            return {"status": "ERROR", "http_status": None, "error_type": "REQUEST_CAP_REACHED", "message": "Request cap reached for this run."}

        token_result = get_access_token()
        if token_result.get("status") != "READY":
            return {**token_result, "data": None}

        access_token = get_cached_access_token()
        if not access_token:
            return {"status": "ERROR", "http_status": None, "error_type": "TOKEN_CACHE_MISSING", "message": "Access token cache is empty.", "data": None}

        body = None
        headers = {"Authorization": f"Bearer {access_token}", "Accept": "application/json"}
        if json_body is not None:
            body = json.dumps(json_body).encode("utf-8")
            headers["Content-Type"] = "application/json"

        url = self._url(path, params)
        started = time.time()
        started_at = utc_now()
        retry_count = 0
        last_error = None

        for attempt in range(len(BACKOFF_SECONDS) + 1):
            if self.request_count:
                time.sleep(self.config.request_sleep_seconds)
            self.request_count += 1
            request = urllib.request.Request(url, data=body, method=method, headers=headers)
            try:
                with urllib.request.urlopen(request, timeout=45) as response:
                    text = response.read().decode("utf-8", errors="replace")
                    parsed = json.loads(text) if text else {}
                    result = {
                        "status": "READY" if response.status < 400 else "ERROR",
                        "http_status": response.status,
                        "error_type": None,
                        "message": "Request completed.",
                        "data": parsed,
                    }
                    self._log(path, method, request_type, started_at, started, result, retry_count)
                    return result
            except urllib.error.HTTPError as exc:
                last_error = exc
                if exc.code in RETRYABLE_STATUS and attempt < len(BACKOFF_SECONDS):
                    retry_count += 1
                    time.sleep(BACKOFF_SECONDS[attempt])
                    continue
                message = self._message_for_status(exc.code)
                result = {
                    "status": "ERROR",
                    "http_status": exc.code,
                    "error_type": "HTTP_ERROR",
                    "message": message,
                    "data": None,
                }
                self._log(path, method, request_type, started_at, started, result, retry_count)
                return result
            except Exception as exc:
                last_error = exc
                if attempt < len(BACKOFF_SECONDS):
                    retry_count += 1
                    time.sleep(BACKOFF_SECONDS[attempt])
                    continue
                result = {
                    "status": "ERROR",
                    "http_status": 599,
                    "error_type": exc.__class__.__name__,
                    "message": str(exc),
                    "data": None,
                }
                self._log(path, method, request_type, started_at, started, result, retry_count)
                return result

        result = {"status": "ERROR", "http_status": 599, "error_type": "UNKNOWN", "message": str(last_error), "data": None}
        self._log(path, method, request_type, started_at, started, result, retry_count)
        return result

    def get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        return self.request("GET", path, params=params)

    def post(self, path: str, json_body: dict[str, Any] | None = None) -> dict[str, Any]:
        return self.request("POST", path, json_body=json_body, request_type="read_probe")

    def _log(self, path: str, method: str, request_type: str, started_at: str, started: float, result: dict[str, Any], retry_count: int) -> None:
        data = result.get("data")
        rows = len(data) if isinstance(data, list) else 1 if data else 0
        log_request(
            {
                "started_at": started_at,
                "finished_at": utc_now(),
                "endpoint": path,
                "method": method,
                "request_type": request_type,
                "status": result.get("status"),
                "http_status_code": result.get("http_status"),
                "rows_fetched": rows,
                "has_more": 0,
                "next_url": None,
                "error_code": result.get("error_type"),
                "error_message": result.get("message"),
                "retry_count": retry_count,
                "duration_seconds": round(time.time() - started, 3),
            }
        )

    @staticmethod
    def _message_for_status(status: int) -> str:
        return {
            401: "Token/auth issue.",
            403: "Permission or endpoint access issue.",
            404: "Not found, wrong ID, or not under this seller.",
            422: "Invalid parameters for this endpoint.",
            500: "Flipkart API internal error.",
            503: "Flipkart API unavailable.",
            599: "Network timeout or upstream transport failure.",
        }.get(status, f"HTTP {status}.")
