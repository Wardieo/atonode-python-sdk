"""Authorized customer dataset registry, lineage and bulk raw exports."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .storage import ProjectStorageClient
import json
from pathlib import Path
from urllib.parse import urlencode

from ._types import FilePath, Identifier, JSONDict
from .data import ProjectDataClient
from .experiences import identifier


class ProjectDatasetClient(ProjectDataClient):
    def __init__(
        self, *, api_url: str, api_key: str, project_id: Identifier, timeout: float = 15
    ) -> None:
        super().__init__(api_url=api_url, api_key=api_key, project_id=project_id, timeout=timeout)
        self._base = self._base.removesuffix("/data") + "/datasets"
        self._max_response_bytes = 20 * 1024 * 1024

    def datasets(self, **query: Any) -> JSONDict:
        return self._request("?" + urlencode(query))

    def create(self, name: str, description: str = "") -> JSONDict:
        return self._request("", "POST", dict(name=name, description=description))

    def dataset(self, dataset_id: Identifier) -> JSONDict:
        return self._request("/" + identifier(dataset_id))

    def register_version(self, dataset_id: Identifier, **definition: Any) -> JSONDict:
        return self._request("/" + identifier(dataset_id) + "/versions", "POST", definition)

    def manifest(self, dataset_id: Identifier, version_id: Identifier) -> JSONDict:
        return self._request(
            "/" + identifier(dataset_id) + "/versions/" + identifier(version_id) + "/manifest"
        )

    def download_url(self, dataset_id: Identifier, version_id: Identifier) -> JSONDict:
        return self._request(
            "/" + identifier(dataset_id) + "/versions/" + identifier(version_id) + "/download"
        )

    def delete_dataset(self, dataset_id: Identifier) -> JSONDict:
        return self._request("/" + identifier(dataset_id), "DELETE")

    def download_version(
        self,
        dataset_id: Identifier,
        version_id: Identifier,
        directory: FilePath,
        *,
        storage_client: ProjectStorageClient,
        max_bytes: int = 1024**3,
    ) -> JSONDict:
        manifest: JSONDict = self.manifest(dataset_id, version_id)["data"]
        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        files = {a["file_id"]: a for a in manifest.get("artifacts", [])}
        for source in manifest.get("sources", []):
            for file in source["files"]:
                files[file["id"]] = {
                    **file,
                    "file_id": file["id"],
                    "size_bytes": file["verified_bytes"] or 0,
                }
        total = sum(f["size_bytes"] for f in files.values())
        if not 0 < max_bytes <= 10 * 1024**3 or total > max_bytes:
            raise ValueError("Dataset exceeds download limit")
        for file_id, entry in files.items():
            file_id = identifier(file_id)
            storage_client.download_file(
                file_id, directory / (file_id + ".bin"), max_bytes=entry["size_bytes"]
            )
        # No source-supplied paths are used as local paths.
        (directory / "manifest.json").write_text(json.dumps(manifest, indent=2))
        return manifest


class ProjectPipelineClient(ProjectDataClient):
    def __init__(
        self, *, api_url: str, api_key: str, project_id: Identifier, timeout: float = 15
    ) -> None:
        super().__init__(api_url=api_url, api_key=api_key, project_id=project_id, timeout=timeout)
        self._base = self._base.removesuffix("/data") + "/pipelines"

    def webhooks(self) -> JSONDict:
        return self._request("/webhooks")

    def create_webhook(self, url: str, topics: list[str]) -> JSONDict:
        return self._request("/webhooks", "POST", dict(url=url, topics=topics))

    def set_webhook_enabled(self, hook_id: Identifier, enabled: bool) -> JSONDict:
        return self._request("/webhooks/" + identifier(hook_id), "PATCH", dict(enabled=enabled))

    def deliveries(self, **query: Any) -> JSONDict:
        return self._request("/deliveries?" + urlencode(query))

    def retry_delivery(self, delivery_id: Identifier) -> JSONDict:
        return self._request("/deliveries/" + identifier(delivery_id) + "/retry", "POST")
