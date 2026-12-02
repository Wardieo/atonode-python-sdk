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
