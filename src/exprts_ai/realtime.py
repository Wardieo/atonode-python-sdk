"""Project-scoped polling subscriptions; no credentials in URLs or event payloads."""

import random
import threading
from collections.abc import Iterator, Sequence
from typing import cast
from urllib.parse import urlencode

from ._types import Identifier, JSONDict
from .data import ProjectDataClient
from .errors import APIError, TransportError
from .experiences import identifier


class ProjectRealtimeClient(ProjectDataClient):
    def __init__(
        self, *, api_url: str, api_key: str, project_id: Identifier, timeout: float = 15
    ) -> None:
        super().__init__(api_url=api_url, api_key=api_key, project_id=project_id, timeout=timeout)
        self._base = self._base.removesuffix("/data") + "/realtime"
        self.diagnostics: JSONDict = {}

    def connect(self, topics: Sequence[str], *, stream_ids: Sequence[Identifier] = ()) -> JSONDict:
        return cast(
            JSONDict,
            self._request(
                "/connections", "POST", dict(topics=list(topics), stream_ids=list(stream_ids))
            )["data"],
        )

    def poll(self, connection_id: str, *, after: int) -> JSONDict:
        result = self._request(
            "/connections/" + identifier(connection_id) + "/events?" + urlencode({"after": after})
        )
        self.diagnostics = result["meta"]
        return result

    def disconnect(self, connection_id: str) -> JSONDict:
        return self._request("/connections/" + identifier(connection_id), "DELETE")

    def events(
        self,
        topics: Sequence[str],
        *,
        stream_ids: Sequence[Identifier] = (),
        after: int | None = None,
        stop: threading.Event | None = None,
    ) -> Iterator[JSONDict]:
        """Blocking iterator. Retain sequence for resume; inspect diagnostics for gaps.

        Consume outside robot loops. Stop is a threading.Event. Events are at-least
        once on reconnect; deduplicate by project and sequence. No callback queue.
        """
        stop = stop if stop is not None else threading.Event()
        connection: JSONDict | None = None
        delay = 1
        cursor = after
        try:
            while not stop.is_set():
                try:
                    if connection is None:
                        connection = self.connect(topics, stream_ids=stream_ids)
                        if cursor is None:
                            cursor = int(connection["cursor"])
                    assert cursor is not None
                    result = self.poll(connection["id"], after=cursor)
                    delay = 1
                    yield from result["data"]
                    cursor = result["meta"]["cursor"]
                    stop.wait(result["meta"]["poll_interval_seconds"])
                except (APIError, TransportError) as error:
                    if isinstance(error, APIError) and error.status_code == 410:
                        connection = None
                    elif isinstance(error, APIError) and not error.retryable:
                        raise
                    wait = random.uniform(delay / 2, delay)
                    if isinstance(error, APIError) and error.retry_after:
                        wait = max(wait, error.retry_after)
                    self.diagnostics = {**self.diagnostics, "reconnecting": True}
                    stop.wait(wait)
                    delay = min(60, delay * 2)
        finally:
            if connection:
                try:
                    self.disconnect(connection["id"])
                except (APIError, TransportError):
                    pass  # Lease expires even when explicit disconnect cannot reach backend.
