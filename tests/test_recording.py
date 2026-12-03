"""Recording policies never transmit from the caller's control thread."""

import threading
from datetime import datetime, timezone
from unittest.mock import patch
from uuid import uuid4

from exprts_ai.recording import StreamRecorder


class Client:
    def __init__(self, mode):
        self.policy = dict(
            mode=mode, historical_hz=10, live_hz=1, interval_seconds=60, buffer_samples=3
        )
        self.sent = []
        self.delivered = threading.Event()

    def get_stream(self, id):
        return {"schema_version": 1, "policy": self.policy}

    def ingest_stream(self, id, batch):
        self.sent.append((threading.current_thread().name, batch))
        self.delivered.set()


def record(recorder, seq):
    return recorder.record({"angle": 1}, timestamp=datetime.now(timezone.utc), sequence=seq)


def test_disabled_and_overflow_are_bounded():
    client = Client("disabled")
    with StreamRecorder(client, str(uuid4()), capacity=2) as recorder:
        assert record(recorder, 1) is False
        assert not recorder.queue and not client.sent
    client = Client("continuous")
    with StreamRecorder(client, str(uuid4()), capacity=2) as recorder:
        with patch("exprts_ai.recording.time.monotonic", side_effect=[0, 2, 4]):
            for seq in range(3):
                record(recorder, seq)
        assert len(recorder.queue) == 2
        assert recorder.dropped_samples == 4


def test_event_rolling_buffer_and_independent_live_sampling():
    client = Client("event")
    with StreamRecorder(client, str(uuid4())) as recorder:
        with patch("exprts_ai.recording.time.monotonic", side_effect=[0, 0.11, 0.22, 0.33]):
            for seq in range(4):
                record(recorder, seq)
        assert [s["sequence"] for s in recorder.buffer] == [1, 2, 3]
        assert all(live for _, live in recorder.queue)
        with patch("exprts_ai.recording.time.monotonic", return_value=0.34):
            recorder.trigger()
        assert [s["sequence"] for s, live in recorder.queue if not live] == [1, 2, 3]


def test_worker_sends_batch_off_caller_thread():
    client = Client("continuous")
    with StreamRecorder(client, str(uuid4())) as recorder:
        record(recorder, 1)
        assert client.delivered.wait(5)
        assert client.sent[0][0] == "exprts-stream-recorder"
        assert client.sent[0][1]["samples"][0]["sequence"] == 1


def test_episode_and_interval_modes_gate_history():
    client = Client("episode")
    with StreamRecorder(client, str(uuid4())) as recorder:
        with patch("exprts_ai.recording.time.monotonic", side_effect=[0, 1, 2]):
            record(recorder, 1)
            recorder.begin_episode()
            record(recorder, 2)
            recorder.end_episode()
            record(recorder, 3)
        assert [s["sequence"] for s, live in recorder.queue if not live] == [2]
    client = Client("interval")
    with StreamRecorder(client, str(uuid4())) as recorder:
        with patch("exprts_ai.recording.time.monotonic", side_effect=[0, 30, 61]):
            for seq in range(3):
                record(recorder, seq)
        assert [s["sequence"] for s, live in recorder.queue if not live] == [0, 2]


def test_named_pre_post_window_cooldown_and_maximum_duration():
    client = Client("event")
    client.policy.update(
        event_name="impact",
        pre_event_seconds=1,
        post_event_seconds=2,
        max_recording_seconds=3,
        cooldown_seconds=10,
    )
    with StreamRecorder(client, str(uuid4())) as recorder:
        clock = [0.0]
        with patch("exprts_ai.recording.time.monotonic", side_effect=lambda: clock[0]):
            for seq in range(3):
                clock[0] = float(seq)
                record(recorder, seq)
            clock[0] = 2.1
            assert recorder.trigger(event="impact")
            assert [s["sequence"] for s, live in recorder.queue if not live] == [2]
            clock[0] = 2.5
            assert not recorder.trigger(event="impact")
            record(recorder, 3)
            clock[0] = 3.5
            record(recorder, 4)
            clock[0] = 4.2
            record(recorder, 5)
            assert [s["sequence"] for s, live in recorder.queue if not live] == [2, 3, 4]
            assert [s["sequence"] for s in recorder.buffer] == [5]
            assert not recorder.trigger(event="impact")
            assert recorder.trigger_count == 1


def test_rolling_byte_duration_bounds_and_policy_batch_cap():
    client = Client("on_demand")
    client.policy.update(buffer_samples=100, buffer_bytes=16384, buffer_seconds=1, batch_size=10)
    with StreamRecorder(client, str(uuid4()), batch_size=50) as recorder:
        assert recorder.batch_size == 10
        clock = [0.0]
        with patch("exprts_ai.recording.time.monotonic", side_effect=lambda: clock[0]):
            for seq in range(3):
                clock[0] = seq * 0.2
                recorder.record(
                    {"a": "x" * 4000, "b": "x" * 4000, "c": "x" * 1000},
                    timestamp=datetime.now(timezone.utc),
                    sequence=seq,
                )
            assert len(recorder.buffer) == 1 and recorder._buffer_bytes <= 16384
            clock[0] = 2.0
            recorder.trigger()
            assert not [s for s, live in recorder.queue if not live]


def test_application_reports_are_background_and_never_include_payload():
    class ReportingClient(Client):
        def __init__(self):
            super().__init__("disabled")
            self.reports = []
            self.applied = threading.Event()

        def get_stream(self, id):
            return {**super().get_stream(id), "recording_protocol": 2}

        def report_recording_policy(self, id, report):
            self.reports.append((threading.current_thread().name, report))
            if report["status"] == "applied":
                self.applied.set()

    client = ReportingClient()
    with StreamRecorder(client, str(uuid4())):
        assert client.applied.wait(3)
        assert [r["status"] for _, r in client.reports] == ["acknowledged", "applied"]
        assert all(name == "exprts-stream-recorder" for name, _ in client.reports)
        assert all("values" not in report for _, report in client.reports)
