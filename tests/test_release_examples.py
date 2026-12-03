"""The public offline example must run against real recorder/buffer interfaces."""

import io
import json
import runpy
from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

from atonode import OfflineBuffer, StreamRecorder


def test_offline_example_preserves_source_sample_across_restart(tmp_path, monkeypatch):
    import atonode

    resource = {
        "schema_version": 1,
        "policy": {"mode": "continuous", "historical_hz": 10, "live_hz": 1, "buffer_samples": 10},
    }
    config = tmp_path / "resource.json"
    config.write_text(json.dumps(resource))
    stream = str(uuid4())
    directory = tmp_path / "buffer"
    for key, value in {
        "ATONODE_STREAM_ID": stream,
        "ATONODE_BUFFER_SCOPE": "test/project/robot",
        "ATONODE_BUFFER_DIR": str(directory),
        "ATONODE_RESOURCE_JSON": str(config),
    }.items():
        monkeypatch.setenv(key, value)
    client = Mock()
    client.__enter__ = Mock(return_value=client)
    client.__exit__ = Mock(return_value=False)
    client.recorder.side_effect = lambda id, **kw: StreamRecorder(client, id, **kw)
    monkeypatch.setattr(atonode, "AtonodeClient", lambda: client)
    # Keep delivery offline: no background network consumer during this replay.
    monkeypatch.setattr(OfflineBuffer, "start", lambda self, *args, **kwargs: self)
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps({
        "values": {"angle": 1.25}, "timestamp": "2026-12-03T01:00:00+00:00", "sequence": 7,
    }) + "\n"))
    example = Path(__file__).resolve().parents[1] / "examples/offline_recording.py"
    runpy.run_path(str(example), run_name="__main__")
    buffer = OfflineBuffer(directory, scope="test/project/robot")
    try:
        assert buffer.status()["pending"] == 1
        assert buffer.sync_once(client)
        payload = client.ingest_stream.call_args.args[1]
        assert payload["schema_version"] == 1
        assert payload["samples"][0]["values"] == {"angle": 1.25}
        assert payload["samples"][0]["sequence"] == 7
        assert payload["samples"][0]["timestamp"].startswith("2026-12-03T01:00:00")
        client.get_stream.assert_not_called()
    finally:
        buffer.close()
