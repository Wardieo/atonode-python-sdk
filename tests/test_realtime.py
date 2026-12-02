import threading
from unittest.mock import Mock
from uuid import uuid4

import pytest

from exprts_ai import APIError, ProjectRealtimeClient


def client():
    return ProjectRealtimeClient(
        api_url="https://api.example",
        api_key="exprts_sk_" + "a" * 24 + "_" + "b" * 43,
        project_id=str(uuid4()),
    )


def test_cursor_preserved_after_expired_lease_and_diagnostics():
    c = client()
    stop = threading.Event()
    c.connect = Mock(
        side_effect=[{"id": str(uuid4()), "cursor": 4}, {"id": str(uuid4()), "cursor": 10}]
    )

    def poll(_id, *, after):
        if c.connect.call_count == 1:
            raise APIError(410)
        assert after == 4  # Do not skip retained events when replacing a lease.
        stop.set()
        return {
            "data": [{"sequence": 5, "topic": "robot"}],
            "meta": {"cursor": 5, "poll_interval_seconds": 0, "gap": True},
        }

    c.poll = Mock(side_effect=poll)
    c.disconnect = Mock()
    assert list(c.events(["robot"], stop=stop)) == [{"sequence": 5, "topic": "robot"}]
    c.disconnect.assert_called_once()


def test_permission_errors_are_not_retried():
    c = client()
    c.connect = Mock(side_effect=APIError(403))
    with pytest.raises(APIError):
        next(c.events(["robot"]))
    assert c.connect.call_count == 1
