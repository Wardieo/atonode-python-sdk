"""Server-side project data APIs. Never embed project API keys in browser apps."""

import json
import re
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import ProxyHandler, Request, build_opener
from uuid import UUID

from ._types import Identifier, JSONDict
from .errors import APIError, ProtocolError, TransportError
from .transport import _NoRedirects, retry_after


class ProjectDataClient:
    def __init__(
        self, *, api_url: str, api_key: str, project_id: Identifier, timeout: float = 15
    ) -> None:
        origin = urlsplit(api_url)
        if (
            origin.scheme not in ("https", "http")
            or not origin.hostname
            or origin.username
            or origin.password
            or origin.path not in ("", "/")
            or origin.query
            or origin.fragment
            or (
                origin.scheme == "http" and origin.hostname not in ("localhost", "127.0.0.1", "::1")
            )
        ):
            raise ValueError("Use an HTTPS API origin")
        if not re.fullmatch(r"(?:atonode|exprts)_sk_[0-9a-f]{24}_[A-Za-z0-9_-]{43}", api_key):
            raise ValueError("Project API key required")
        if not 0 < timeout <= 60:
            raise ValueError("Invalid timeout")
        self._base = api_url.rstrip("/") + "/v1/projects/" + str(UUID(str(project_id))) + "/data"
        self._key = api_key
        self._timeout = timeout
        self._opener = build_opener(ProxyHandler({}), _NoRedirects())

    def _request(self, path: str, method: str = "GET", data: JSONDict | None = None) -> JSONDict:
        body = json.dumps(data, allow_nan=False).encode() if data is not None else None
        if body and len(body) > 2 * 1024 * 1024:
            raise ValueError("Request exceeds 2 MiB")
        req = Request(
            self._base + path,
            data=body,
            method=method,
            headers={"Authorization": "Bearer " + self._key, "Content-Type": "application/json"},
        )
        try:
            with self._opener.open(req, timeout=self._timeout) as response:
                raw = response.read(getattr(self, "_max_response_bytes", 4 * 1024 * 1024) + 1)
        except HTTPError as error:
            code = error.code
            delay = retry_after(error.headers.get("Retry-After"), 3600)
            error.close()
            raise APIError(code, delay) from None
        except (URLError, OSError):
            raise TransportError("Data API unavailable") from None
        if len(raw) > getattr(self, "_max_response_bytes", 4 * 1024 * 1024):
            raise ProtocolError("Response limit exceeded")
        try:
            decoded = json.loads(raw)
            if not isinstance(decoded, dict):
                raise ProtocolError("Expected JSON object response")
            return decoded
        except ValueError:
            raise ProtocolError("Invalid JSON response") from None

    def resources(self, kind: str = "table") -> JSONDict:
        return self._request("/resources?" + urlencode({"kind": kind}))

    def create_resource(self, **definition: Any) -> JSONDict:
        return self._request("/resources", "POST", definition)

    def update_resource(self, resource_id: Identifier, **definition: Any) -> JSONDict:
        return self._request("/resources/" + str(UUID(str(resource_id))), "PATCH", definition)

    def records(self, table_id: Identifier, **query: Any) -> JSONDict:
        return self._request("/tables/" + str(UUID(str(table_id))) + "/records?" + urlencode(query))

    def insert(self, table_id: Identifier, values: JSONDict, schema_version: int = 1) -> JSONDict:
        return self._request(
            "/tables/" + str(UUID(str(table_id))) + "/records",
            "POST",
            dict(values=values, schema_version=schema_version),
        )

    def update(
        self, table_id: Identifier, record_id: Identifier, values: JSONDict, schema_version: int = 1
    ) -> JSONDict:
        return self._request(
            "/tables/" + str(UUID(str(table_id))) + "/records/" + str(UUID(str(record_id))),
            "PATCH",
            dict(values=values, schema_version=schema_version),
        )

    def delete(self, table_id: Identifier, record_id: Identifier) -> JSONDict:
        return self._request(
            "/tables/" + str(UUID(str(table_id))) + "/records/" + str(UUID(str(record_id))),
            "DELETE",
        )

    def samples(self, stream_id: Identifier, **query: Any) -> JSONDict:
        return self._request(
            "/streams/" + str(UUID(str(stream_id))) + "/samples?" + urlencode(query)
        )

    def latest(self, stream_id: Identifier, robot_id: Identifier) -> JSONDict:
        return self._request(
            "/streams/" + str(UUID(str(stream_id))) + "/latest?" + urlencode({"robot_id": robot_id})
        )
