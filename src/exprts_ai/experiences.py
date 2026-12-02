"""Blocking experience APIs for trusted server integrations, outside control loops."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .storage import ProjectStorageClient
from urllib.parse import urlencode
from uuid import UUID

from ._types import FilePath, Identifier, JSONDict
from .data import ProjectDataClient


def identifier(value: Identifier) -> str:
    return str(UUID(str(value)))


class ProjectExperienceClient(ProjectDataClient):
    def __init__(
        self, *, api_url: str, api_key: str, project_id: Identifier, timeout: float = 15
    ) -> None:
        super().__init__(api_url=api_url, api_key=api_key, project_id=project_id, timeout=timeout)
        self._base = self._base.removesuffix("/data") + "/experiences"

    def tasks(self, **query: Any) -> JSONDict:
        return self._request("/tasks?" + urlencode(query))

    def create_task(self, **definition: Any) -> JSONDict:
        return self._request("/tasks", "POST", definition)

    def episodes(self, **query: Any) -> JSONDict:
        return self._request("/episodes?" + urlencode(query))

    def create_episode(self, **definition: Any) -> JSONDict:
        return self._request("/episodes", "POST", definition)

    def episode(self, episode_id: Identifier) -> JSONDict:
        return self._request("/episodes/" + identifier(episode_id))

    def events(self, episode_id: Identifier, **query: Any) -> JSONDict:
        return self._request("/episodes/" + identifier(episode_id) + "/events?" + urlencode(query))

    def append_events(self, episode_id: Identifier, events: list[JSONDict]) -> JSONDict:
        return self._request(
            "/episodes/" + identifier(episode_id) + "/events", "POST", {"events": events}
        )

    def complete_episode(self, episode_id: Identifier, **outcome: Any) -> JSONDict:
        return self._request("/episodes/" + identifier(episode_id) + "/complete", "POST", outcome)

    def export_episodes(self, episode_ids: list[Identifier]) -> JSONDict:
        self._max_response_bytes = 20 * 1024 * 1024
        return self._request(
            "/exports", "POST", {"episode_ids": [identifier(e) for e in episode_ids]}
        )

    def download_episodes(
        self,
        episode_ids: list[Identifier],
        directory: FilePath,
        *,
        storage_client: ProjectStorageClient,
        max_bytes: int = 1024**3,
    ) -> JSONDict:
        import json
        from pathlib import Path

        manifest: JSONDict = self.export_episodes(episode_ids)["data"]
        total = sum(f["verified_bytes"] or 0 for f in manifest["files"])
        if not 0 < max_bytes <= 10 * 1024**3 or total > max_bytes:
            raise ValueError("Export exceeds download limit")
        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        for file in manifest["files"]:
            storage_client.download_file(
                file["id"],
                directory / (identifier(file["id"]) + ".bin"),
                max_bytes=file["verified_bytes"] or 0,
            )
        (directory / "manifest.json").write_text(json.dumps(manifest, indent=2))
        return manifest
