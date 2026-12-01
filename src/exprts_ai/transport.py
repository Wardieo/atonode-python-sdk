"""Bounded standard-library HTTP transport. No redirects or ambient proxies."""

import json
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from http.client import HTTPException
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from .config import Config
from .errors import APIError, AuthenticationError, ProtocolError, TransportError

MAX_RESPONSE_BYTES = 65536


class _NoRedirects(HTTPRedirectHandler):
    def redirect_request(
        self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> None:
        return None


def retry_after(value: str | None, maximum: float) -> float | None:
    if not value:
        return None
    try:
        seconds = (
            float(int(value))
            if value.isdigit()
            else (parsedate_to_datetime(value) - datetime.now(timezone.utc)).total_seconds()
        )
        return min(maximum, max(0.0, seconds))
    except (TypeError, ValueError, OverflowError):
        return None


class HTTPTransport:
    def __init__(self, config: Config):
        self._config = config
        # System proxies can leak bearer credentials when configured incorrectly.
        self._opener = build_opener(ProxyHandler({}), _NoRedirects())

    def request(self, operation: str, payload: dict[str, str] | None = None) -> Any:
        if operation not in ("verify", "heartbeat"):
            raise ValueError("Unsupported device operation")
        request = Request(
            self._config.api_url + "/v1/device/" + operation,
            data=json.dumps(payload, allow_nan=False).encode() if payload is not None else None,
            headers={
                "Authorization": "Bearer " + self._config.device_token,
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": "exprts-ai/0.1.0",
            },
        )
        try:
            with self._opener.open(request, timeout=self._config.timeout) as response:
                if response.status != 200:
                    raise APIError(response.status)
                raw = response.read(MAX_RESPONSE_BYTES + 1)
        except HTTPError as error:
            status = error.code
            delay = retry_after(error.headers.get("Retry-After"), self._config.max_retry_after)
            error.close()
            cls = AuthenticationError if status in (401, 403) else APIError
            raise cls(status, delay) from None
        except (URLError, OSError, TimeoutError, HTTPException):
            raise TransportError("Exprts connection unavailable") from None
        if len(raw) > MAX_RESPONSE_BYTES:
            raise ProtocolError("Device response exceeds size limit")
        try:
            result = json.loads(raw)
            if not isinstance(result, dict) or "data" not in result:
                raise ValueError
            return result["data"]
        except (ValueError, UnicodeError, RecursionError):
            raise ProtocolError("Invalid JSON response") from None
