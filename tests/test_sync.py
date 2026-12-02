import threading
from unittest.mock import Mock
from uuid import uuid4

import pytest

from exprts_ai import APIError, OfflineBuffer, TransportError


def spool(tmp_path, **kw):
    return OfflineBuffer(tmp_path, scope="https://api.example/project/robot", **kw)


def test_restart_replays_same_key_and_integrity(tmp_path):
    stream = str(uuid4())
    b = spool(tmp_path)
    b.enqueue("ingest_stream", {"samples": [{"sequence": 7}]}, stream_id=stream, samples=1)
    client = Mock()
    client.ingest_stream.side_effect = TransportError()
    assert not b.sync_once(client)
    original = client.ingest_stream.call_args.args[1]
    b.close()
    b = spool(tmp_path)
    b.retry(1)
    client.ingest_stream.side_effect = None
    assert b.sync_once(client)
    assert client.ingest_stream.call_args.args[1] == original
    assert b.status()["completed"] == 1 and b.status()["pending"] == 0
    b.close()


def test_overflow_persists_gap_counters(tmp_path):
    stream = str(uuid4())
    b = spool(tmp_path, max_jobs=1, overflow="drop_oldest")
    b.enqueue("ingest_stream", {"samples": [1]}, stream_id=stream, samples=4)
    b.enqueue("ingest_stream", {"samples": [2]}, stream_id=stream, samples=3)
    assert b.status()["dropped_samples"] == 4
    assert b.status()["pending"] == 1
    b.close()
    b = spool(tmp_path)
    assert b.status()["dropped_jobs"] == 1
    b.close()


def test_terminal_error_blocks_fifo_and_requires_explicit_retry(tmp_path):
    b = spool(tmp_path)
    b.enqueue("create_episode", {"task_id": str(uuid4())})
    b.enqueue("create_episode", {"task_id": str(uuid4())})
    c = Mock()
    c.create_episode.side_effect = APIError(403)
    assert not b.sync_once(c)
    assert not b.sync_once(c)
    assert c.create_episode.call_count == 1
    assert b.status()["blocked"] == 1
    b.discard(1)
    c.create_episode.side_effect = None
    assert b.sync_once(c)
    b.close()


def test_tampering_never_transmits_and_scope_is_bound(tmp_path):
    b = spool(tmp_path)
    b.enqueue("create_episode", {})
    b.db.execute("UPDATE jobs SET payload='{}'")
    b.db.commit()
    c = Mock()
    assert not b.sync_once(c)
    c.create_episode.assert_not_called()
    b.close()
    with pytest.raises(ValueError, match="another"):
        OfflineBuffer(tmp_path, scope="another-project")


def test_reject_and_live_never_persist(tmp_path):
    b = spool(tmp_path, max_jobs=1)
    stream = str(uuid4())
    with pytest.raises(ValueError):
        b.enqueue("ingest_stream", {"live": True}, stream_id=stream)
    b.enqueue("create_episode", {})
    assert b.enqueue("ingest_stream", {}, stream_id=stream, samples=5) is None
    assert b.status()["dropped_samples"] == 5
    b.close()


def test_file_snapshot_survives_source_change_and_retries(tmp_path):
    source = tmp_path / "source.bin"
    source.write_bytes(b"original")
    b = spool(tmp_path / "buffer")
    b.enqueue_file(source)
    source.write_bytes(b"changed")
    c = Mock()
    seen = []

    def send(path, **kwargs):
        seen.append((path.read_bytes(), kwargs["idempotency_key"]))
        if len(seen) == 1:
            raise TransportError()

    c.upload_file.side_effect = send
    assert not b.sync_once(c)
    b.retry(1)
    assert b.sync_once(c)
    assert seen[0] == seen[1] and seen[0][0] == b"original"
    b.close()


def test_background_worker_and_single_consumer(tmp_path):
    b = spool(tmp_path)
    b.enqueue("create_episode", {})
    sent = threading.Event()
    c = Mock()
    c.create_episode.side_effect = lambda **kw: sent.set()
    b.start(c)
    assert sent.wait(3)
    with pytest.raises(RuntimeError, match="already owns"):
        spool(tmp_path)
    assert b.close()


def test_recorder_closes_into_durable_queue_without_network(tmp_path):
    from datetime import datetime, timezone

    from exprts_ai import StreamRecorder

    b = spool(tmp_path)
    c = Mock()
    resource = {
        "schema_version": 1,
        "policy": {"mode": "continuous", "buffer_samples": 10, "historical_hz": 10, "live_hz": 10},
    }
    recorder = StreamRecorder(c, str(uuid4()), resource=resource, offline_buffer=b)
    recorder.record({"angle": 1.5}, timestamp=datetime.now(timezone.utc), sequence=1)
    assert recorder.close() is True
    assert b.status()["pending"] == 1
    c.get_stream.assert_not_called()
    c.ingest_stream.assert_not_called()
    assert b.sync_once(c)
    b.close()
