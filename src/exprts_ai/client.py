"""Background connectivity never touches robot control or framework objects."""

from typing import TYPE_CHECKING, Any

from ._types import Identifier, JSONDict

if TYPE_CHECKING:
    from .recording import StreamRecorder

import platform
import random
import threading
from dataclasses import dataclass
from enum import Enum

from .config import Config
from .errors import (
    APIError,
    AuthenticationError,
    ConfigurationError,
    ExprtsError,
    ProtocolError,
    TransportError,
)
from .models import DeviceInfo
from .transport import HTTPTransport


class ConnectionState(str, Enum):
    STOPPED = "stopped"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    RETRYING = "retrying"
    AUTHENTICATION_FAILED = "authentication_failed"
    FAILED = "failed"


@dataclass(frozen=True)
class ConnectionStatus:
    state: ConnectionState
    device: DeviceInfo | None
    error: str | None


class ExprtsClient:
    """Robot device client. ``start`` is nonblocking; direct requests are blocking.

    Credentials identify the robot on the server. No project or robot IDs are sent.
    Instances own one background worker and serialize their HTTP requests.
    """

    def __init__(
        self,
        *,
        api_url: str | None = None,
        device_token: str | None = None,
        timeout: float = 3.0,
        max_backoff: float = 30.0,
        max_retry_after: float = 300.0,
        integration: str = "python",
        runtime: str | None = None,
        system_telemetry: bool = True,
    ):
        self._config = Config.from_env(
            api_url=api_url,
            device_token=device_token,
            timeout=timeout,
            max_backoff=max_backoff,
            max_retry_after=max_retry_after,
        )
        self._payload: JSONDict = {
            "integration": integration,
            "runtime": runtime if runtime is not None else "python-" + platform.python_version(),
            "client_version": "0.4.0",
        }
        for value in self._payload.values():
            if (
                not isinstance(value, str)
                or not 1 <= len(value.strip()) <= 100
                or any(ord(c) < 32 for c in value)
                or "atonode_dev_" in value
                or "atonode_sk_" in value
                or "exprts_dev_" in value
                or "exprts_sk_" in value
            ):
                raise ConfigurationError(
                    "Client metadata must be 1–100 characters "
                    "without credentials or control characters"
                )
        self._system_enabled = system_telemetry
        self._system_config: JSONDict = {}
        self._system_due = 0.0
        self._system_config_due = 0.0
        from .system_telemetry import SystemSampler

        self._system_sampler = SystemSampler()
        self._transport = HTTPTransport(self._config)
        self._http_lock = threading.Lock()
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._connected = threading.Event()
        self._thread: threading.Thread | None = None
        self._status = ConnectionStatus(ConnectionState.STOPPED, None, None)

    @property
    def status(self) -> ConnectionStatus:
        with self._lock:
            return self._status

    @property
    def is_connected(self) -> bool:
        return self._connected.is_set()

    def _set_status(
        self, state: ConnectionState, device: DeviceInfo | None = None, error: str | None = None
    ) -> None:
        with self._lock:
            self._status = ConnectionStatus(state, device or self._status.device, error)
            if state == ConnectionState.CONNECTED:
                self._connected.set()
            else:
                self._connected.clear()

    def set_location(
        self, latitude: float | None, longitude: float | None = None, *, source: str = "configured"
    ) -> None:
        """Cache a fix for subsequent heartbeats; no network or GPS discovery.

        Pass None to stop sending fixes. The server retains the last reported position.
        Call from your GPS integration when a fix changes, outside the control loop.
        """
        import math

        if latitude is None:
            with self._lock:
                self._payload.pop("location", None)
            return
        if (
            type(latitude) not in (int, float)
            or type(longitude) not in (int, float)
            or longitude is None
            or not math.isfinite(latitude)
            or not math.isfinite(longitude)
            or not -90 <= latitude <= 90
            or not -180 <= longitude <= 180
            or source not in ("gps", "configured", "simulation")
        ):
            raise ConfigurationError("Valid latitude, longitude and location source are required")
        with self._lock:
            self._payload["location"] = {
                "latitude": latitude,
                "longitude": longitude,
                "source": source,
            }

    def _request(self, operation: str) -> DeviceInfo:
        with self._http_lock:
            with self._lock:
                payload = dict(self._payload) if operation == "heartbeat" else None
            result = DeviceInfo.parse(
                self._transport.request(
                    operation,
                    payload,
                )
            )
            previous = self.status.device
            if previous and (previous.robot_id, previous.project_id) != (
                result.robot_id,
                result.project_id,
            ):
                raise ProtocolError("Device identity changed unexpectedly")
            with self._lock:
                self._status = ConnectionStatus(self._status.state, result, self._status.error)
            return result

    def verify(self) -> DeviceInfo:
        """Validate credentials without marking the robot connected or retrying."""
        try:
            return self._request("verify")
        except ExprtsError as error:
            self._record_failure(error)
            raise

    def heartbeat(self) -> DeviceInfo:
        """Send one heartbeat; failures propagate without automatic retries."""
        try:
            result = self._request("heartbeat")
        except ExprtsError as error:
            self._record_failure(error)
            raise
        self._set_status(ConnectionState.CONNECTED, result)
        return result

    def _record_failure(self, error: ExprtsError) -> None:
        state = ConnectionState.RETRYING
        if isinstance(error, AuthenticationError):
            state = ConnectionState.AUTHENTICATION_FAILED
        elif isinstance(error, ProtocolError) or (
            isinstance(error, APIError) and not error.retryable
        ):
            state = ConnectionState.FAILED
        self._set_status(state, error=str(error))

    def connect(self) -> DeviceInfo:
        """Verify and send the first heartbeat synchronously, without retries."""
        self.verify()
        return self.heartbeat()

    def start(self) -> "ExprtsClient":
        """Start one background worker. A stopped client can be restarted."""
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                raise RuntimeError("Connectivity worker is already running")
            self._stop.clear()
            self._set_status(ConnectionState.CONNECTING)
            self._thread = threading.Thread(
                target=self._run, name="exprts-connectivity", daemon=True
            )
            self._thread.start()
        return self

    def stop(self, timeout: float | None = None) -> bool:
        """Interrupt retry waits and join the worker; return whether it stopped.

        An in-flight HTTP request cannot be cancelled. The default join budget is
        the configured socket timeout plus one second. Never call from a control loop.
        """
        self._stop.set()
        self._connected.clear()
        with self._lock:
            thread = self._thread
        if thread is not None:
            thread.join(self._config.timeout + 1 if timeout is None else timeout)
        stopped = thread is None or not thread.is_alive()
        if stopped:
            self._set_status(ConnectionState.STOPPED)
        return stopped

    close = stop

    def wait_until_connected(self, timeout: float = 10.0) -> bool:
        """Wait up to timeout seconds for a successful heartbeat."""
        return self._connected.wait(timeout)

    def _run(self) -> None:
        verified = False
        delay = 1.0
        try:
            while not self._stop.is_set():
                try:
                    if not verified:
                        self.verify()
                        verified = True
                    result = self.heartbeat()
                    self._collect_system_telemetry()
                    delay = 1.0
                    self._stop.wait(result.heartbeat_interval_seconds)
                except AuthenticationError as error:
                    self._set_status(ConnectionState.AUTHENTICATION_FAILED, error=str(error))
                    return
                except (TransportError, APIError) as error:
                    if isinstance(error, APIError) and not error.retryable:
                        self._set_status(ConnectionState.FAILED, error=str(error))
                        return
                    verified = False
                    self._set_status(ConnectionState.RETRYING, error=str(error))
                    wait = random.uniform(
                        min(delay, self._config.max_backoff) / 2,
                        min(delay, self._config.max_backoff),
                    )
                    if isinstance(error, APIError) and error.retry_after is not None:
                        wait = max(wait, error.retry_after)
                    self._stop.wait(wait)
                    delay = min(delay * 2, self._config.max_backoff)
                except ProtocolError as error:
                    self._set_status(ConnectionState.FAILED, error=str(error))
                    return
                except Exception:
                    # Do not expose arbitrary exception messages or thread tracebacks.
                    self._set_status(
                        ConnectionState.FAILED, error="Unexpected connectivity failure"
                    )
                    return
        finally:
            if self._stop.is_set():
                self._set_status(ConnectionState.STOPPED)

    def _collect_system_telemetry(self) -> None:
        """Best-effort, bounded host telemetry on the background connectivity worker."""
        import time
        from datetime import datetime, timezone
        from uuid import uuid4

        if not self._system_enabled or time.monotonic() < self._system_due:
            return
        self._system_due = time.monotonic() + 60
        try:
            if time.monotonic() >= self._system_config_due:
                self._system_config_due = time.monotonic() + 60
                with self._http_lock:
                    self._system_config = self._transport.request(
                        "system-telemetry/configuration", {}
                    )
            cfg = self._system_config
            if cfg.get("enabled") is not True or not isinstance(cfg.get("stream_id"), str):
                return
            interval = max(30, min(600, int(cfg.get("interval_seconds", 60))))
            self._system_due = time.monotonic() + interval
            allowed = cfg.get("enabled_metrics", [])
            values = {
                k: v
                for k, v in self._system_sampler.read().items()
                if k == "measurement_source" or k in allowed
            }
            if len(values) < 2:
                return
            self.ingest_stream(
                cfg["stream_id"],
                {
                    "idempotency_key": uuid4().hex,
                    "schema_version": cfg["schema_version"],
                    "samples": [
                        {
                            "timestamp": datetime.now(timezone.utc).isoformat(),
                            "sequence": time.time_ns(),
                            "values": values,
                        }
                    ],
                    "capture": "continuous",
                    "calibration": {"monitored_device": "sdk_host"},
                },
            )
        except Exception:
            # Unsupported hosts/servers, quota failures and revoked permissions must
            # never change connectivity state or block robot control.
            return

    def __enter__(self) -> "ExprtsClient":
        return self.start()

    def __exit__(self, *_: object) -> None:
        self.stop()

    def report_sync(self, report: JSONDict) -> JSONDict:
        """Send a bounded offline-buffer report (blocking; use its worker)."""
        with self._http_lock:
            return self._transport.request("synchronization/report", report)

    def get_stream(self, stream_id: Identifier) -> JSONDict:
        """Fetch the assigned schema and recording policy (blocking)."""
        from uuid import UUID

        with self._http_lock:
            return self._transport.request("streams/" + str(UUID(str(stream_id))))

    def ingest_stream(self, stream_id: Identifier, batch: JSONDict) -> JSONDict:
        """Submit a bounded batch (blocking); prefer recorder() in robot loops."""
        from uuid import UUID

        with self._http_lock:
            return self._transport.request(
                "streams/" + str(UUID(str(stream_id))) + "/batches", batch
            )

    def report_recording_policy(self, stream_id: Identifier, report: JSONDict) -> JSONDict:
        """Report device-applied policy and bounded local diagnostics (blocking)."""
        from uuid import UUID

        with self._http_lock:
            return self._transport.request(
                "streams/" + str(UUID(str(stream_id))) + "/configuration-report", report
            )

    def recorder(self, stream_id: Identifier, **options: Any) -> "StreamRecorder":
        from .recording import StreamRecorder

        return StreamRecorder(self, stream_id, **options)

    def get_task(self, task_id: Identifier) -> JSONDict:
        from uuid import UUID

        with self._http_lock:
            return self._transport.request("experiences/tasks/" + str(UUID(str(task_id))))

    def create_episode(self, **definition: Any) -> JSONDict:
        """Start an episode for this robot (blocking, outside control loops)."""
        with self._http_lock:
            return self._transport.request("experiences/episodes", definition)

    def append_events(self, episode_id: Identifier, events: list[JSONDict]) -> JSONDict:
        from uuid import UUID

        with self._http_lock:
            return self._transport.request(
                "experiences/episodes/" + str(UUID(str(episode_id))) + "/events", {"events": events}
            )

    def complete_episode(self, episode_id: Identifier, **outcome: Any) -> JSONDict:
        from uuid import UUID

        with self._http_lock:
            return self._transport.request(
                "experiences/episodes/" + str(UUID(str(episode_id))) + "/complete", outcome
            )
