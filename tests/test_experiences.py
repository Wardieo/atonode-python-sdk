"""Exercise transfer boundaries, integrity failure and device API paths."""

import hashlib
import io
from unittest.mock import Mock
from uuid import uuid4

import pytest

from exprts_ai import ExprtsClient, ProjectExperienceClient, ProjectStorageClient, ProtocolError


def options():
    return dict(
        api_url="http://localhost:8000",
        api_key="exprts_sk_" + "a" * 24 + "_" + "b" * 43,
        project_id=str(uuid4()),
    )


def test_project_and_device_experience_paths():
    client = ProjectExperienceClient(**options())
    client._request = Mock(return_value={"data": {}})
    eid = str(uuid4())
    client.create_task(name="Cup", instructions="Pick up", idempotency_key="task-1")
    client.append_events(eid, [{"sequence": 0}])
    assert client._request.call_args.args == (
        "/episodes/" + eid + "/events",
        "POST",
        {"events": [{"sequence": 0}]},
    )
    device = ExprtsClient(
        api_url="http://localhost:8000", device_token="exprts_dev_" + "a" * 24 + "_" + "b" * 43
    )
    device._transport = Mock()
    device.append_events(eid, [{"sequence": 0}])
    device._transport.request.assert_called_with(
        "experiences/episodes/" + eid + "/events", {"events": [{"sequence": 0}]}
    )
    with pytest.raises(ValueError):
        client.episode("../escape")


def test_upload_uses_capability_without_project_bearer(tmp_path):
    source = tmp_path / "depth.bin"
    source.write_bytes(b"abcdef")
    client = ProjectStorageClient(**options())
    fid = str(uuid4())
    client._request = Mock(
        side_effect=[
            {"data": {"id": fid, "state": "reserved", "part_size": 3}},
            {"data": {"parts": []}},
            {"data": {"url": "https://bucket.example/1", "headers": {}}},
            {"data": {"url": "https://bucket.example/2", "headers": {}}},
            {"data": {"id": fid, "state": "ready"}},
        ]
    )
    client._opener = Mock()
    client._opener.open.side_effect = [io.BytesIO(), io.BytesIO()]
    client.upload_file(source, idempotency_key="file-1")
    calls = client._opener.open.call_args_list
    assert [c.args[0].data for c in calls] == [b"abc", b"def"]
    assert all(not c.args[0].has_header("Authorization") for c in calls)
    definition = client._request.call_args_list[0].args[2]
    assert definition["sha256"] == hashlib.sha256(b"abcdef").hexdigest()


def test_download_checksum_failure_keeps_destination_and_cleans_temp(tmp_path):
    client = ProjectStorageClient(**options())
    fid = str(uuid4())
    dest = tmp_path / "original"
    dest.write_bytes(b"keep")
    client._request = Mock(
        side_effect=[
            {
                "data": {
                    "state": "ready",
                    "verified_bytes": 3,
                    "sha256": hashlib.sha256(b"abc").hexdigest(),
                }
            },
            {"data": {"url": "https://bucket.example/download"}},
        ]
    )
    client._opener = Mock()
    client._opener.open.return_value = io.BytesIO(b"bad")
    with pytest.raises(ProtocolError):
        client.download_file(fid, dest)
    assert dest.read_bytes() == b"keep"
    assert list(tmp_path.iterdir()) == [dest]
    with pytest.raises(ProtocolError):
        client._capability("https://bucket.example", headers={"Authorization": "secret"})
    with pytest.raises(ProtocolError):
        client._capability("http://external.example")


def test_upload_resume_skips_acknowledged_parts_and_finishes_assembled_object(tmp_path):
    source = tmp_path / 'camera.bin'
    source.write_bytes(b'abcdef')
    client = ProjectStorageClient(**options())
    fid = str(uuid4())
    client._request = Mock(side_effect=[
        {'data': {'id':fid, 'state':'reserved', 'part_size':3}},
        {'data': {'parts':[{'PartNumber':1,'Size':3}]}},
        {'data': {'url':'https://bucket.example/2','headers':{}}},
        {'data': {'id':fid,'state':'ready'}},
    ])
    client._opener = Mock()
    client._opener.open.return_value = io.BytesIO()
    client.upload_file(source, idempotency_key='resume')
    assert client._opener.open.call_count == 1
    assert client._opener.open.call_args.args[0].data == b'def'
    client._request = Mock(side_effect=[
        {'data': {'id':fid, 'state':'reserved', 'part_size':3}},
        {'data': {'assembled':True, 'parts':[]}},
        {'data': {'id':fid,'state':'ready'}},
    ])
    client._opener.reset_mock()
    client.upload_file(source, idempotency_key='resume')
    client._opener.open.assert_not_called()
