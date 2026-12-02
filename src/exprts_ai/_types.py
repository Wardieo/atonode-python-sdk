"""Shared SDK contracts. JSON documents have customer-defined fields."""

from pathlib import Path
from typing import Any, Protocol
from uuid import UUID

JSONDict = dict[str, Any]
Identifier = str | UUID
FilePath = str | Path


class StreamWriter(Protocol):
    def get_stream(self, stream_id: Identifier) -> JSONDict: ...
    def ingest_stream(self, stream_id: Identifier, batch: JSONDict) -> JSONDict: ...


class EpisodeWriter(Protocol):
    def create_episode(self, **definition: Any) -> JSONDict: ...
    def append_events(self, episode_id: Identifier, events: list[JSONDict]) -> JSONDict: ...
    def complete_episode(self, episode_id: Identifier, **outcome: Any) -> JSONDict: ...


class FileUploader(Protocol):
    def upload_file(
        self,
        path: FilePath,
        *,
        idempotency_key: str,
        content_type: str = "application/octet-stream",
        **metadata: Any,
    ) -> JSONDict: ...
