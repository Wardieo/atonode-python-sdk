"""Phase 7 verified multipart storage. Bearer keys never reach capability URLs."""

import hashlib
import os
import tempfile
from http.client import HTTPResponse
from pathlib import Path
from typing import Any, cast
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request

from ._types import FilePath, Identifier, JSONDict
from .data import ProjectDataClient
from .errors import APIError, ProtocolError, TransportError
from .experiences import identifier
from .transport import retry_after


class ProjectStorageClient(ProjectDataClient):
    def __init__(
        self, *, api_url: str, api_key: str, project_id: Identifier, timeout: float = 15
    ) -> None:
        super().__init__(api_url=api_url, api_key=api_key, project_id=project_id, timeout=timeout)
        self._base = self._base.removesuffix("/data") + "/storage"

    def files(self, **query: Any) -> JSONDict:
        return self._request("/files?" + urlencode(query))

    def file(self, file_id: Identifier) -> JSONDict:
        return self._request("/files/" + identifier(file_id))

    def reserve(self, **definition: Any) -> JSONDict:
        return self._request("/uploads", "POST", definition)

    def authorize_part(self, file_id: Identifier, number: int) -> JSONDict:
        if type(number) is not int or not 1 <= number <= 10000:
            raise ValueError("Invalid part number")
        return self._request("/files/" + identifier(file_id) + "/parts/" + str(number), "POST")

    def complete(self, file_id: Identifier) -> JSONDict:
        return self._request("/files/" + identifier(file_id) + "/complete", "POST")

    def download_url(self, file_id: Identifier) -> JSONDict:
        return self._request("/files/" + identifier(file_id) + "/download", "POST")

    def delete_file(self, file_id: Identifier) -> JSONDict:
        return self._request("/files/" + identifier(file_id), "DELETE")

    def _capability(
        self,
        url: str,
        *,
        method: str = "GET",
        data: bytes | None = None,
        headers: dict[str, str] | None = None,
    ) -> HTTPResponse:
        origin = urlsplit(url)
        if origin.scheme != "https" and not (
            origin.scheme == "http" and origin.hostname in ("localhost", "127.0.0.1", "::1")
        ):
            raise ProtocolError("Invalid storage capability origin")
        if not origin.hostname or origin.username or origin.password or origin.fragment:
            raise ProtocolError("Invalid storage capability URL")
        headers = headers or {}
        if any(
            key.lower() in ("authorization", "cookie", "proxy-authorization") for key in headers
        ):
            raise ProtocolError("Unexpected credential header")
        try:
            return cast(
                HTTPResponse,
                self._opener.open(
                    Request(url, data=data, method=method, headers=headers), timeout=self._timeout
                ),
            )
        except HTTPError as error:
            code = error.code
            delay = retry_after(error.headers.get("Retry-After"), 3600)
            error.close()
            raise APIError(code, delay) from None
        except (URLError, OSError):
            raise TransportError("Storage transfer unavailable") from None

    def upload_file(
        self,
        path: FilePath,
        *,
        idempotency_key: str,
        content_type: str = "application/octet-stream",
        **metadata: Any,
    ) -> JSONDict:
        """Resume the same reservation using its idempotency key; no implicit retries."""
        path = Path(path)
        with path.open("rb") as source:
            digest = hashlib.sha256()
            size = 0
            while chunk := source.read(1024 * 1024):
                digest.update(chunk)
                size += len(chunk)
            item = self.reserve(
                name=path.name,
                size_bytes=size,
                sha256=digest.hexdigest(),
                idempotency_key=idempotency_key,
                content_type=content_type,
                **metadata,
            )["data"]
            if item["state"] == "ready":
                return {"data": item}
            part_size = item["part_size"]
            if type(part_size) is not int or not 1 <= part_size <= 64 * 1024 * 1024:
                raise ProtocolError("Unsupported storage part size")
            remote = self.file(item["id"])["data"]
            if remote.get("assembled"):
                return self.complete(item["id"])
            uploaded = {p["PartNumber"]: p["Size"] for p in remote.get("parts", [])}
            source.seek(0)
            number = 1
            while chunk := source.read(part_size):
                if uploaded.get(number) == len(chunk):
                    number += 1
                    continue
                capability = self.authorize_part(item["id"], number)["data"]
                with self._capability(
                    capability["url"], method="PUT", data=chunk, headers=capability["headers"]
                ):
                    pass
                number += 1
            return self.complete(item["id"])

    def download_file(
        self, file_id: Identifier, destination: FilePath, *, max_bytes: int = 1024 * 1024 * 1024
    ) -> Path:
        """Stream to disk and verify SHA-256 before atomically replacing destination."""
        item = self.file(file_id)["data"]
        expected = item["verified_bytes"]
        if item["state"] != "ready" or type(expected) is not int or not 0 < expected <= max_bytes:
            raise ValueError("File unavailable or exceeds download limit")
        capability = self.download_url(file_id)["data"]
        destination = Path(destination)
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as output:
                temporary = output.name
                digest = hashlib.sha256()
                size = 0
                with self._capability(capability["url"]) as source:
                    while chunk := source.read(1024 * 1024):
                        size += len(chunk)
                        if size > expected:
                            raise ProtocolError("Download exceeds verified size")
                        digest.update(chunk)
                        output.write(chunk)
                if size != expected or digest.hexdigest() != item["sha256"]:
                    raise ProtocolError("Download integrity check failed")
            os.replace(temporary, destination)
            temporary = None
        finally:
            if temporary:
                os.unlink(temporary)
        return destination
