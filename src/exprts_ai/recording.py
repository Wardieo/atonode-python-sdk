"""Bounded recording outside control loops with optional persistent synchronization."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ._types import Identifier, JSONDict, StreamWriter

if TYPE_CHECKING:
    from .sync import OfflineBuffer

import json
import sqlite3
import threading
import time
from collections import deque
from datetime import datetime, timezone
from uuid import UUID, uuid4


class StreamRecorder:
    """Call record() with source time/sequence; HTTP runs in a daemon worker.

    Construct/configure before starting control loops. Overflow drops newest data
    and increments dropped_samples. close() has a bounded join deadline.
    """

    def __init__(
        self,
        client: StreamWriter,
        stream_id: Identifier,
        *,
        capacity: int = 1000,
        batch_size: int = 100,
        calibration: JSONDict | None = None,
        offline_buffer: OfflineBuffer | None = None,
        resource: JSONDict | None = None,
    ) -> None:
        self.client = client
        self.stream_id = str(UUID(str(stream_id)))
        if not 1 <= capacity <= 10000 or not 1 <= batch_size <= 1000:
            raise ValueError("Invalid recorder bounds")
        self.offline_buffer = offline_buffer
        self.resource = resource if resource is not None else client.get_stream(self.stream_id)
        self.policy = self.resource["policy"]
        self.calibration = dict(calibration or {})
        self.queue: deque[tuple[JSONDict, bool]] = deque()
        self.buffer: deque[JSONDict] = deque(maxlen=self.policy["buffer_samples"])
        self.capacity = capacity
        self.batch_size = batch_size
        self.dropped_samples = 0
        self.sent_samples = 0
        self.failed_batches = 0
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._historical = -float("inf")
        self._live = -float("inf")
        self._interval = -float("inf")
        self._episode = False
        self._last_sequence = -1
        self._last_timestamp: datetime | None = None
        self._thread = threading.Thread(
            target=self._run, daemon=True, name="exprts-stream-recorder"
        )
        self._thread.start()

    def begin_episode(self) -> None:
        self._episode = True

    def end_episode(self) -> None:
        self._episode = False

    def _enqueue(self, sample: JSONDict, live: bool = False) -> None:
        if len(self.queue) >= self.capacity:
            self.dropped_samples += 1
        else:
            self.queue.append((sample, live))
            self._wake.set()

    def record(self, values: JSONDict, *, timestamp: datetime, sequence: int) -> bool:
        # Bound input size before copying. Invalid values are rejected locally.
        if not isinstance(timestamp, datetime) or timestamp.tzinfo is None:
            raise ValueError("Timezone-aware source timestamp required")
        if type(sequence) is not int or sequence < 0:
            raise ValueError("Nonnegative sequence required")
        if len(values) > 64 or any(
            type(v) not in (str, int, float, bool, type(None))
            or (isinstance(v, str) and len(v) > 4096)
            for v in values.values()
        ):
            raise ValueError("Sample exceeds field limits")
        sample: JSONDict = {
            "timestamp": timestamp.astimezone(timezone.utc).isoformat(),
            "sequence": sequence,
            "values": dict(values),
        }
        if len(json.dumps(sample, allow_nan=False).encode()) > 16384:
            raise ValueError("Sample exceeds 16 KiB")
        clock = time.monotonic()
        with self._lock:
            if self._stop.is_set():
                return False
            if sequence <= self._last_sequence:
                raise ValueError("Sequence must increase")
            if self._last_timestamp is not None and timestamp < self._last_timestamp:
                raise ValueError("Source timestamps must not go backwards")
            self._last_timestamp = timestamp
            self._last_sequence = sequence
            mode = self.policy["mode"]
            if mode == "disabled":
                return False
            if (
                mode in ("event", "on_demand")
                and clock - self._historical >= 1 / self.policy["historical_hz"]
            ):
                self.buffer.append(sample)
                self._historical = clock
            if clock - self._live >= 1 / self.policy["live_hz"]:
                self._enqueue(sample, True)
                self._live = clock
            historical = (
                mode == "continuous"
                or (mode == "episode" and self._episode)
                or (
                    mode == "interval" and clock - self._interval >= self.policy["interval_seconds"]
                )
            )
            if historical and clock - self._historical >= 1 / self.policy["historical_hz"]:
                self._enqueue(sample)
                self._historical = clock
                if mode == "interval":
                    self._interval = clock
            return True

    def trigger(self) -> None:
        with self._lock:
            if self.policy["mode"] not in ("event", "on_demand"):
                raise ValueError("Stream is not trigger-based")
            for sample in self.buffer:
                self._enqueue(sample)
            self.buffer.clear()

    def _run(self) -> None:
        while not self._stop.is_set():
            self._wake.wait(0.25)
            self._wake.clear()
            if self._stop.wait(2):
                break
            with self._lock:
                if not self.queue:
                    continue
                samples: list[JSONDict] = []
                live = self.queue[0][1]
                size = 0
                remaining: deque[tuple[JSONDict, bool]] = deque()
                while self.queue:
                    sample, entry_live = self.queue.popleft()
                    length = len(json.dumps(sample).encode())
                    if (
                        entry_live == live
                        and len(samples) < self.batch_size
                        and size + length <= 512 * 1024
                    ):
                        samples.append(sample)
                        size += length
                    else:
                        remaining.append((sample, entry_live))
                self.queue = remaining
            payload = {
                "idempotency_key": uuid4().hex,
                "schema_version": self.resource["schema_version"],
                "samples": samples,
                "capture": self.policy["mode"]
                if self.policy["mode"] != "live_only"
                else "continuous",
                "live": live,
                "calibration": self.calibration,
            }
            if self.offline_buffer is not None and not live:
                try:
                    job = self.offline_buffer.enqueue(
                        "ingest_stream", payload, stream_id=self.stream_id, samples=len(samples)
                    )
                    if job is None:
                        self.dropped_samples += len(samples)
                except (OSError, ValueError, RuntimeError, sqlite3.Error):
                    self.failed_batches += 1
                    self.dropped_samples += len(samples)
                continue
            succeeded = False
            for attempt in range(3):
                try:
                    self.client.ingest_stream(self.stream_id, payload)
                    succeeded = True
                    self.sent_samples += len(samples)
                    break
                except Exception:
                    self.failed_batches += 1
                    if self._stop.wait(min(2**attempt, 4)):
                        break
            if not succeeded:
                self.dropped_samples += len(samples)

    def close(self, timeout: float = 5) -> bool:
        self._stop.set()
        self._wake.set()
        self._thread.join(max(0, min(timeout, 60)))
        if self._thread.is_alive():
            return False
        with self._lock:
            pending = list(self.queue)
            self.queue.clear()
        if self.offline_buffer is None:
            self.dropped_samples += len(pending)
            return True
        historical = [sample for sample, live in pending if not live]
        self.dropped_samples += sum(1 for _, live in pending if live)
        # Graceful shutdown persists historical jobs. Live updates are never replayed.
        for start in range(0, len(historical), min(self.batch_size, 30)):
            samples = historical[start : start + min(self.batch_size, 30)]
            try:
                job = self.offline_buffer.enqueue(
                    "ingest_stream",
                    {
                        "idempotency_key": uuid4().hex,
                        "schema_version": self.resource["schema_version"],
                        "samples": samples,
                        "capture": self.policy["mode"],
                        "live": False,
                        "calibration": self.calibration,
                    },
                    stream_id=self.stream_id,
                    samples=len(samples),
                )
                if job is None:
                    self.dropped_samples += len(samples)
            except (OSError, ValueError, RuntimeError, sqlite3.Error):
                self.failed_batches += 1
                self.dropped_samples += len(samples)
        return True

    def __enter__(self) -> StreamRecorder:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()
