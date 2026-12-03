import json
import threading
import time
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

import pytest

from exprts_ai import (
    APIError,
    AuthenticationError,
    Config,
    ConfigurationError,
    ConnectionState,
    DeviceInfo,
    ExprtsClient,
    ProtocolError,
)
from exprts_ai.transport import retry_after

TOKEN = "exprts_dev_" + "a" * 24 + "_" + "b" * 43


def device():
    return dict(
        authenticated=True,
        project_id=str(uuid4()),
        robot_id=str(uuid4()),
        heartbeat_interval_seconds=1,
        heartbeat_timeout_seconds=3,
        server_time="2026-12-01T00:00:00Z",
        last_heartbeat_at=None,
    )


@pytest.fixture
def server():
    class Server(ThreadingHTTPServer):
        daemon_threads = True

    responses = []
    requests = []
    data = device()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            self.handle_request()

        def do_POST(self):
            self.handle_request()

        def handle_request(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            requests.append((self.command, self.path, self.headers.get("Authorization"), body))
            status, headers, response = responses.pop(0) if responses else (200, {}, {"data": data})
            encoded = response if isinstance(response, bytes) else json.dumps(response).encode()
            self.send_response(status)
            for key, value in headers.items():
                self.send_header(key, value)
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

    http = Server(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=http.serve_forever, daemon=True)
    thread.start()
    client = ExprtsClient(
        api_url=f"http://127.0.0.1:{http.server_port}",
        device_token=TOKEN,
        max_backoff=0.02,
        max_retry_after=0.02,
    )
    yield client, requests, responses, data
    client.stop()
    http.shutdown()
    http.server_close()
    thread.join()


@pytest.mark.parametrize(
    "url",
    [
        "http://example.com",
        "ftp://localhost",
        "https://user:pass@example.com",
        "https://example.com/v1",
        "https://example.com?secret=yes",
        "https://example.com/#fragment",
        "https://example.com:bad",
        "https://example.com:0",
        "https://exa\nmple.com",
        "",
        "//localhost",
    ],
)
def test_rejects_unsafe_urls(url):
    with pytest.raises(ConfigurationError):
        Config(url, TOKEN)


@pytest.mark.parametrize(
    "token", ["", "secret", "exprts_sk_" + "a" * 24 + "_" + "b" * 43, TOKEN + "\n"]
)
def test_device_credentials_only(token):
    with pytest.raises(ConfigurationError):
        Config("https://api.example.test", token)


@pytest.mark.parametrize("value", [0, -1, float("inf"), float("nan"), True, 61])
def test_timeout_validation(value):
    with pytest.raises(ConfigurationError):
        Config("https://api.example.test", TOKEN, timeout=value)


def test_env_and_secret_repr(monkeypatch):
    monkeypatch.setenv("EXPRTS_API_URL", "https://env.example.test")
    monkeypatch.setenv("EXPRTS_DEVICE_TOKEN", TOKEN)
    config = Config.from_env(api_url="https://explicit.example.test/")
    assert config.api_url == "https://explicit.example.test"
    assert TOKEN not in repr(config)
    assert TOKEN not in repr(ExprtsClient())


@pytest.mark.parametrize("metadata", [TOKEN, "exprts_sk_secret", "a" * 101, "", "line\nbreak"])
def test_metadata_validation(metadata):
    with pytest.raises(ConfigurationError):
        ExprtsClient(device_token=TOKEN, integration=metadata)


def test_wire_contract(server):
    client, requests, _, data = server
    assert client.verify().robot_id == DeviceInfo.parse(data).robot_id
    assert not client.is_connected
    client.connect()
    assert [row[:2] for row in requests] == [
        ("GET", "/v1/device/verify"),
        ("GET", "/v1/device/verify"),
        ("POST", "/v1/device/heartbeat"),
    ]
    assert all(row[2] == "Bearer " + TOKEN for row in requests)
    payload = json.loads(requests[-1][3])
    assert set(payload) == {"integration", "runtime", "client_version"}
    assert client.is_connected


@pytest.mark.parametrize("status", [401, 403, 422, 429, 503])
def test_errors_are_sanitized(server, status):
    client, _, responses, _ = server
    responses.append((status, {"Retry-After": "999999"}, {"error": TOKEN}))
    with pytest.raises(APIError) as info:
        client.heartbeat()
    assert info.value.status_code == status
    assert TOKEN not in str(info.value)
    assert info.value.retry_after == 0.02
    assert isinstance(info.value, AuthenticationError) == (status in (401, 403))
    assert not client.is_connected


def test_redirect_never_receives_credentials(server):
    client, requests, responses, _ = server
    responses.append((302, {"Location": client._config.api_url + "/stolen"}, b""))
    with pytest.raises(APIError):
        client.verify()
    assert len(requests) == 1


@pytest.mark.parametrize("body", [b"not-json", b"{}", b"[]", b"x" * 65537, b'{"data":null}'])
def test_protocol_errors(server, body):
    client, _, responses, _ = server
    responses.append((200, {}, body))
    with pytest.raises(ProtocolError):
        client.verify()


@pytest.mark.parametrize(
    "field,value",
    [
        ("authenticated", False),
        ("robot_id", "invalid"),
        ("heartbeat_interval_seconds", True),
        ("heartbeat_interval_seconds", 0),
        ("heartbeat_timeout_seconds", 1),
        ("server_time", "2026-12-01T00:00:00"),
    ],
)
def test_response_validation(field, value):
    data = device()
    data[field] = value
    with pytest.raises(ProtocolError):
        DeviceInfo.parse(data)


def until(predicate):
    deadline = time.monotonic() + 3
    while not predicate() and time.monotonic() < deadline:
        time.sleep(0.005)
    assert predicate()


def test_background_retry_reverify_and_restart(server):
    client, requests, responses, _ = server
    responses.extend([(503, {}, b""), (429, {"Retry-After": "1"}, b"")])
    client.start()
    assert client.wait_until_connected(3)
    assert [row[1] for row in requests][:4] == ["/v1/device/verify"] * 3 + ["/v1/device/heartbeat"]
    with pytest.raises(RuntimeError):
        client.start()
    assert client.stop()
    assert not client.is_connected
    count = len(requests)
    client.start()
    assert client.wait_until_connected(3)
    assert len(requests) > count


def test_revocation_stops_worker_without_retry_storm(server):
    client, requests, responses, data = server
    responses.extend([(200, {}, {"data": data}), (401, {}, {"error": TOKEN})])
    client.start()
    until(lambda: client.status.state == ConnectionState.AUTHENTICATION_FAILED)
    time.sleep(0.04)
    assert len(requests) == 2
    assert not client.is_connected
    assert TOKEN not in repr(client.status)


def test_stop_interrupts_long_retry_wait(server):
    client, requests, responses, _ = server
    client._config = Config(client._config.api_url, TOKEN, max_retry_after=300)
    client._transport._config = client._config
    responses.append((429, {"Retry-After": "300"}, b""))
    client.start()
    until(lambda: client.status.state == ConnectionState.RETRYING)
    started = time.monotonic()
    assert client.stop()
    assert time.monotonic() - started < 0.5
    assert len(requests) == 1


def test_context_manager_and_protocol_failure(server):
    client, _, responses, _ = server
    responses.append((200, {}, b"bad"))
    with client:
        until(lambda: client.status.state == ConnectionState.FAILED)
    assert client.status.state == ConnectionState.STOPPED


def test_retry_after_formats():
    assert retry_after("12", 60) == 12
    assert retry_after("999", 60) == 60
    assert retry_after("bad", 60) is None
    future = format_datetime(datetime.now(timezone.utc) + timedelta(seconds=30))
    assert 28 < retry_after(future, 60) <= 30


def test_robot_identity_cannot_change(server):
    client, _, responses, _ = server
    client.connect()
    responses.append((200, {}, {"data": device()}))
    with pytest.raises(ProtocolError):
        client.heartbeat()


def test_connect_rejection_clears_previous_connected_status(server):
    client, _, responses, _ = server
    client.connect()
    responses.append((401, {}, b""))
    with pytest.raises(AuthenticationError):
        client.connect()
    assert not client.is_connected
    assert client.status.state == ConnectionState.AUTHENTICATION_FAILED


def test_identity_is_checked_between_verify_and_first_heartbeat(server):
    client, _, responses, data = server
    responses.extend([(200, {}, {"data": data}), (200, {}, {"data": device()})])
    with pytest.raises(ProtocolError):
        client.connect()
    assert client.status.state == ConnectionState.FAILED


@pytest.mark.parametrize("status", [302, 400, 404, 422])
def test_background_does_not_retry_permanent_failures(server, status):
    client, requests, responses, _ = server
    responses.append((status, {}, b""))
    client.start()
    until(lambda: client.status.state == ConnectionState.FAILED)
    time.sleep(0.04)
    assert len(requests) == 1


def test_network_recovery_and_control_loop_independence(server, monkeypatch):
    from exprts_ai import TransportError

    client, _, _, _ = server
    original = client._transport.request
    attempts = []

    def unstable(*args, **kwargs):
        attempts.append(1)
        if len(attempts) <= 2:
            raise TransportError("Atonode connection unavailable")
        return original(*args, **kwargs)

    monkeypatch.setattr(client._transport, "request", unstable)
    client.start()
    # Application work can run while the network worker retries.
    assert sum(range(100)) == 4950
    assert client.wait_until_connected(3)
    assert len(attempts) >= 4


def test_unexpected_worker_error_is_sanitized(server, monkeypatch):
    client, _, _, _ = server

    def broken(*args, **kwargs):
        raise RuntimeError(TOKEN)

    monkeypatch.setattr(client._transport, "request", broken)
    client.start()
    until(lambda: client.status.state == ConnectionState.FAILED)
    assert TOKEN not in repr(client.status)


def test_socket_errors_are_sanitized(server, monkeypatch):
    from exprts_ai import TransportError

    client, _, _, _ = server

    def broken(*args, **kwargs):
        raise TimeoutError(TOKEN)

    monkeypatch.setattr(client._transport._opener, "open", broken)
    with pytest.raises(TransportError) as info:
        client.verify()
    assert TOKEN not in str(info.value)


def test_webots_example_keeps_control_loop_local(monkeypatch):
    import runpy
    import sys
    import types
    from pathlib import Path

    steps = []

    class Robot:
        def getBasicTimeStep(self):
            return 32

        def step(self, timestep):
            steps.append(timestep)
            return 0 if len(steps) < 5 else -1

    module = types.ModuleType("controller")
    module.Robot = Robot
    monkeypatch.setitem(sys.modules, "controller", module)
    monkeypatch.setenv("EXPRTS_DEVICE_TOKEN", "")
    runpy.run_path(str(Path(__file__).parents[1] / "examples/webots_controller.py"))
    assert steps == [32] * 5


def test_location_is_optional_validated_and_sent_on_heartbeat(server):
    client, requests, *_ = server
    client.set_location(14.5995, 120.9842, source="gps")
    client.heartbeat()
    assert json.loads(requests[-1][3])["location"] == {
        "latitude": 14.5995, "longitude": 120.9842, "source": "gps"
    }
    client.set_location(None)
    client.heartbeat()
    assert "location" not in json.loads(requests[-1][3])
    with pytest.raises(ConfigurationError):
        client.set_location(91, 0)
    with pytest.raises(ConfigurationError):
        client.set_location(True, 0)
