"""Bounded recording outside control loops with optional persistent synchronization."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ._types import Identifier, JSONDict, StreamWriter
from .recording_policy import validate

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
        batch_size: int | None = None,
        calibration: JSONDict | None = None,
        offline_buffer: OfflineBuffer | None = None,
        resource: JSONDict | None = None,
    ) -> None:
        self.client = client
        self.stream_id = str(UUID(str(stream_id)))
        if not 1 <= capacity <= 10000 or (batch_size is not None and not 1 <= batch_size <= 1000):
            raise ValueError("Invalid recorder bounds")
        self.offline_buffer = offline_buffer
        self.resource = resource if resource is not None else client.get_stream(self.stream_id)
        try:
            self.policy = validate(self.resource["policy"])
        except ValueError:
            reporter = getattr(client, "report_recording_policy", None)
            if callable(reporter) and self.resource.get("recording_protocol") == 2:
                try:
                    reporter(
                        self.stream_id,
                        {
                            "version": self.resource["schema_version"],
                            "status": "rejected",
                            "error_code": "invalid_configuration",
                        },
                    )
                except Exception:
                    pass  # Preserve the original validation failure, never include payloads.
            raise
        self.calibration = dict(calibration or {})
        self.queue: deque[tuple[JSONDict, bool]] = deque()
        self.buffer: deque[JSONDict] = deque(maxlen=self.policy["buffer_samples"])
        self.capacity = capacity
        self.batch_size = min(
            batch_size if batch_size is not None else self.policy["batch_size"],
            self.policy["batch_size"],
        )
        self._buffer_times: deque[float] = deque()
        self._buffer_sizes: deque[int] = deque()
        self._buffer_bytes = 0
        self._post_until = -float("inf")
        self._last_trigger = -float("inf")
        self.trigger_count = 0
        self.last_triggered_at: str | None = None
        self._source_count = 0
        self._source_bytes = 0
        self._source_first: float | None = None
        self._source_last: float | None = None
        self._report_after = 0.0
        self._acknowledged = False
        self.configuration_report_failures = 0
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
        sample_bytes = len(json.dumps(sample, allow_nan=False).encode())
        if sample_bytes > 16384:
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
            self._source_count += 1
            self._source_bytes += sample_bytes
            if self._source_first is None:
                self._source_first = clock
            self._source_last = clock
            mode = self.policy["mode"]
            if mode == "disabled":
                return False
            if (
                mode in ("event", "on_demand")
                and clock - self._historical >= 1 / self.policy["historical_hz"]
            ):
                self._trim_buffer(clock)
                if clock < self._post_until:
                    self._enqueue(sample)
                else:
                    self._append_buffer(sample, sample_bytes, clock)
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

    def _trim_buffer(self, clock: float) -> None:
        pre = self.policy["pre_event_seconds"]
        window = min(
            self.policy["buffer_seconds"],
            self.policy["max_recording_seconds"] - self.policy["post_event_seconds"],
        )
        if pre is not None:
            window = min(window, pre)
        while self._buffer_times and clock - self._buffer_times[0] > window:
            self.buffer.popleft()
            self._buffer_times.popleft()
            self._buffer_bytes -= self._buffer_sizes.popleft()

    def _append_buffer(self, sample: JSONDict, size: int, clock: float) -> None:
        if not self.policy["buffer_samples"] or self.policy["pre_event_seconds"] == 0:
            return
        while self.buffer and (
            len(self.buffer) >= self.policy["buffer_samples"]
            or self._buffer_bytes + size > self.policy["buffer_bytes"]
        ):
            self.buffer.popleft()
            self._buffer_times.popleft()
            self._buffer_bytes -= self._buffer_sizes.popleft()
        self.buffer.append(sample)
        self._buffer_times.append(clock)
        self._buffer_sizes.append(size)
        self._buffer_bytes += size

    def trigger(self, event: str | None = None) -> bool:
        """Capture a bounded pre/post window; call from application event logic."""
        clock = time.monotonic()
        with self._lock:
            if self._stop.is_set():
                return False
            if self.policy["mode"] not in ("event", "on_demand"):
                raise ValueError("Stream is not trigger-based")
            if self.policy["event_name"] and event != self.policy["event_name"]:
                raise ValueError("Event does not match the configured trigger name")
            if (
                clock < self._post_until
                or clock - self._last_trigger < self.policy["cooldown_seconds"]
            ):
                return False
            self._trim_buffer(clock)
            for sample in self.buffer:
                self._enqueue(sample)
            self.buffer.clear()
            self._buffer_times.clear()
            self._buffer_sizes.clear()
            self._buffer_bytes = 0
            self._last_trigger = clock
            self.trigger_count = min(1000000000, self.trigger_count + 1)
            self.last_triggered_at = datetime.now(timezone.utc).isoformat()
            self._post_until = clock + self.policy["post_event_seconds"]
            return True

    def _report_configuration(self) -> None:
        reporter = getattr(self.client, "report_recording_policy", None)
        if not callable(reporter) or self.resource.get("recording_protocol") != 2:
            return
        clock = time.monotonic()
        if clock < self._report_after:
            return
        self._report_after = clock + 30
        try:
            version = self.resource["schema_version"]
            if not self._acknowledged:
                reporter(self.stream_id, {"version": version, "status": "acknowledged"})
                self._acknowledged = True
            with self._lock:
                self._trim_buffer(clock)
                duration = (
                    self._source_last - self._source_first
                    if self._source_last is not None and self._source_first is not None
                    else 0
                )
                report = {
                    "version": version,
                    "status": "applied",
                    "buffer_samples": len(self.buffer),
                    "buffer_bytes": self._buffer_bytes,
                    "buffer_capacity_samples": self.policy["buffer_samples"],
                    "buffer_capacity_bytes": self.policy["buffer_bytes"],
                    "buffer_duration_seconds": self._buffer_times[-1] - self._buffer_times[0]
                    if len(self._buffer_times) > 1
                    else 0,
                    "queue_samples": len(self.queue),
                    "queue_capacity": self.capacity,
                    "batch_size": self.batch_size,
                    "trigger_count": self.trigger_count,
                    "last_triggered_at": self.last_triggered_at,
                    "source_hz": min(1000000, max(0, (self._source_count - 1) / duration))
                    if duration > 0
                    else None,
                    "average_sample_bytes": self._source_bytes / self._source_count
                    if self._source_count
                    else None,
                }
            reporter(self.stream_id, report)
        except Exception:
            self.configuration_report_failures += 1

    def _run(self) -> None:
        while not self._stop.is_set():
            self._report_configuration()
            self._wake.wait(0.25)
            self._wake.clear()
            if self._stop.wait(self.policy["batch_interval_seconds"]):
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
