"""Reject non-object JSON at transport boundaries before service code uses it."""

import io
from unittest.mock import Mock
from uuid import uuid4

import pytest

from exprts_ai import Config, ProjectDataClient, ProtocolError
from exprts_ai.transport import HTTPTransport


@pytest.mark.parametrize("body", [b"[]", b"null", b'"text"'])
def test_project_transport_requires_object(body):
    client = ProjectDataClient(
        api_url="http://localhost:8000",
        api_key="exprts_sk_" + "a" * 24 + "_" + "b" * 43,
        project_id=uuid4(),
    )
    client._opener = Mock()
    client._opener.open.return_value = io.BytesIO(body)
    with pytest.raises(ProtocolError):
        client.resources()


def test_device_transport_requires_data_object():
    transport = HTTPTransport(
        Config(
            api_url="http://localhost:8000",
            device_token="exprts_dev_" + "a" * 24 + "_" + "b" * 43,
        )
    )
    transport._opener = Mock()
    response = io.BytesIO(b'{"data": []}')
    response.status = 200
    transport._opener.open.return_value = response
    with pytest.raises(ProtocolError):
        transport.request("verify")
