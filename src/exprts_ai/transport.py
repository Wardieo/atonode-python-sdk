"""Bounded standard-library HTTP transport. No redirects or ambient proxies."""

import gzip
import json
import re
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

    def request(self, operation: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        if operation not in (
            "verify",
            "heartbeat",
            "experiences/episodes",
            "synchronization/report",
            "system-telemetry/configuration",
        ) and not re.fullmatch(
            r"(?:streams/[0-9a-f-]{36}(?:/batches|/configuration-report)?|experiences/tasks/[0-9a-f-]{36}|experiences/episodes/[0-9a-f-]{36}/(?:events|complete))",
            operation,
        ):
            raise ValueError("Unsupported device operation")
        encoded = json.dumps(payload, allow_nan=False).encode() if payload is not None else None
        if encoded and len(encoded) > 2 * 1024 * 1024:
            raise ValueError("Request exceeds 2 MiB")
        request = Request(
            self._config.api_url + "/v1/device/" + operation,
            data=gzip.compress(encoded, mtime=0)
            if encoded is not None and operation.endswith("/batches")
            else encoded,
            headers={
                "Authorization": "Bearer " + self._config.device_token,
                "Content-Type": "application/json",
                "Accept": "application/json",
                **({"Content-Encoding": "gzip"} if operation.endswith("/batches") else {}),
                "User-Agent": "atonode_sdk/0.3.1",
            },
        )
        try:
            with self._opener.open(request, timeout=self._config.timeout) as response:
                if response.status not in (200, 201):
                    raise APIError(response.status)
                raw = response.read(MAX_RESPONSE_BYTES + 1)
        except HTTPError as error:
            status = error.code
            delay = retry_after(error.headers.get("Retry-After"), self._config.max_retry_after)
            error.close()
            cls = AuthenticationError if status in (401, 403) else APIError
            raise cls(status, delay) from None
        except (URLError, OSError, TimeoutError, HTTPException):
            raise TransportError("Atonode connection unavailable") from None
        if len(raw) > MAX_RESPONSE_BYTES:
            raise ProtocolError("Device response exceeds size limit")
        try:
            result = json.loads(raw)
            if not isinstance(result, dict) or "data" not in result:
                raise ValueError
            data = result["data"]
            if not isinstance(data, dict):
                raise ValueError("Expected data object")
            return data
        except (ValueError, UnicodeError, RecursionError):
            raise ProtocolError("Invalid JSON response") from None
