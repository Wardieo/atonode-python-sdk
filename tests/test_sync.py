import threading
from unittest.mock import Mock
from uuid import uuid4

import pytest

from exprts_ai import APIError, OfflineBuffer, TransportError
from exprts_ai.errors import ProtocolError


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


def test_report_contains_only_bounded_metadata_and_receipt_ack_time(tmp_path):
    b = spool(tmp_path)
    stream = str(uuid4())
    for _ in range(30):
        b.enqueue(
            "ingest_stream",
            {"samples": [{"private": "never in report"}]},
            stream_id=stream,
            samples=1,
        )
    report = b.report()
    assert report["pending"] == 30 and len(report["jobs"]) == 25
    assert "never in report" not in str(report)
    assert all("payload" not in row for row in report["jobs"])
    client = Mock()
    client.ingest_stream.return_value = {"file_id": str(uuid4())}
    assert b.sync_once(client)
    receipt = b.report()["receipts"][0]
    assert receipt["job_id"] == 1 and receipt["acknowledged_at"]
    assert "private" not in str(receipt)
    b.close()


@pytest.mark.parametrize("report_error", [TransportError, ProtocolError])
def test_reporting_is_opt_in_and_does_not_delete_queue_on_report_failure(tmp_path, report_error):
    b = spool(tmp_path)
    client = Mock()
    called = threading.Event()
    b.enqueue("create_episode", {"task_id": str(uuid4())})
    delivered = threading.Event()
    client.create_episode.side_effect = lambda *args, **kwargs: delivered.set()

    def reporting(payload):
        called.set()
        raise report_error()

    client.report_sync.side_effect = reporting
    b.start(client, report_interval_seconds=30)
    assert called.wait(2)
    assert delivered.wait(2)
    assert b.close()
    assert client.report_sync.call_count == 1


def test_retry_budget_and_explicit_recovery_preserve_attempts(tmp_path):
    b = spool(tmp_path, max_attempts=2)
    b.enqueue("create_episode", {})
    c = Mock()
    c.create_episode.side_effect = TransportError()
    assert not b.sync_once(c)
    b.db.execute("UPDATE jobs SET due=0")
    b.db.commit()
    assert not b.sync_once(c)
    assert b.status()["blocked"] == 1
    assert not b.sync_once(c)
    assert c.create_episode.call_count == 2
    b.retry(1)
    c.create_episode.side_effect = None
    c.create_episode.return_value = {"id": str(uuid4())}
    assert b.sync_once(c)
    events = b.report()["events"]
    assert [e["outcome"] for e in events] == ["acknowledged", "failed", "failed"]
    assert events[0]["attempts"] == 3
    assert all(e["created_at"] and e["first_attempt_at"] for e in events)
    assert all(e["duration_seconds"] >= 0 for e in events)
    b.close()


def test_ack_loss_replay_preserves_timestamps_key_and_single_remote_record(tmp_path):
    b = spool(tmp_path)
    original = {"samples": [{"timestamp": "2025-01-01T00:00:00Z", "sequence": 99}]}
    b.enqueue("ingest_stream", original, stream_id=str(uuid4()), samples=1)
    remote = {}
    c = Mock()

    def ingest(stream, payload):
        key = payload["idempotency_key"]
        remote.setdefault(key, dict(payload))
        if c.ingest_stream.call_count == 1:
            raise TransportError()
        return {"id": str(uuid4())}

    c.ingest_stream.side_effect = ingest
    assert not b.sync_once(c)
    assert b.report()["pending"] == 1
    b.close()
    b = spool(tmp_path)
    b.retry(1)
    assert b.sync_once(c)
    assert len(remote) == 1
    assert next(iter(remote.values()))["samples"] == original["samples"]
    assert b.report()["pending"] == 0
    assert len(b.report()["events"]) == 2
    b.close()


def test_worker_paces_reconnection_and_event_history_is_bounded(tmp_path):
    import time

    b = spool(tmp_path, sync_interval_seconds=0.15)
    for _ in range(3):
        b.enqueue("create_episode", {})
    c = Mock()
    sent = []
    done = threading.Event()

    def send(**kw):
        sent.append(time.monotonic())
        if len(sent) == 3:
            done.set()
        return {"status": "completed"}

    c.create_episode.side_effect = send
    b.start(c)
    assert done.wait(3)
    b._stop.set()
    b._thread.join(2)
    assert all(end - start >= 0.14 for start, end in zip(sent, sent[1:], strict=False))
    for _ in range(105):
        b.enqueue("create_episode", {})
        assert b.sync_once(c)
    assert b.db.execute("SELECT count(*) FROM sync_events").fetchone()[0] == 100
    assert len(b.report()["events"]) == 25
    b.close()


def test_buffer_instance_identity_survives_restart_and_differs_across_directories(tmp_path):
    b = spool(tmp_path / "one")
    identity = b.report()["buffer_id"]
    b.close()
    b = spool(tmp_path / "one")
    assert b.report()["buffer_id"] == identity
    b.close()
    b = spool(tmp_path / "two")
    assert b.report()["buffer_id"] != identity
    b.close()
