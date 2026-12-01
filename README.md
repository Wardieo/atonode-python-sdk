# Exprts.ai Python SDK

Connectivity-only SDK v0.1.0 for Python 3.10+. Distribution: **exprts-ai**. Import: **exprts_ai**. No runtime dependencies.

This source is prepared locally. Installation from PyPI becomes available after a separate release; the commands below currently use a local checkout or wheel.

## Quick start

Register a robot in the customer dashboard and generate its **device credential**. A project API key cannot authenticate a device. Identity is determined by the server; do not supply robot or project IDs.

```bash
python -m pip install /path/to/python-sdk
export EXPRTS_API_URL=https://api.exprts.ai
read -rs -p 'Device credential: ' EXPRTS_DEVICE_TOKEN
export EXPRTS_DEVICE_TOKEN
```

Use your actual API origin. HTTP is allowed only for `localhost`, `127.0.0.1` and `::1` development. URLs must not include `/v1`, credentials, a query, or a fragment. TLS certificate verification stays enabled; redirects and ambient HTTP proxies are disabled.

```python
from exprts_ai import ExprtsClient

with ExprtsClient(integration="custom") as client:
    # start() / entering the context launches a background thread immediately.
    # Put the existing robot application's loop here; do not wait on cloud access.
    run_local_robot_application()
```

For a blocking connectivity check outside a control loop:

```python
from exprts_ai import ExprtsClient, ExprtsError

client = ExprtsClient()  # Reads EXPRTS_API_URL and EXPRTS_DEVICE_TOKEN.
try:
    info = client.connect()  # GET /v1/device/verify, POST /v1/device/heartbeat.
    print(info.robot_id, info.heartbeat_interval_seconds)
except ExprtsError as error:
    print(error)  # SDK error text excludes request credentials and server bodies.
finally:
    client.close()
```

After release the installation command will be `python -m pip install exprts-ai==0.1.0`.

## API

- `ExprtsClient(api_url=None, device_token=None, timeout=3, max_backoff=30, max_retry_after=300, integration="python", runtime=None)`: explicit arguments override environment variables. Default origin is `https://api.exprts.ai`; no connection occurs during initialization.
- `verify() -> DeviceInfo`: blocking credential check, no retries. Does not record a heartbeat.
- `heartbeat() -> DeviceInfo`: blocking single heartbeat, no retries.
- `connect() -> DeviceInfo`: blocking verify followed by heartbeat, no retries.
- `start() -> ExprtsClient`: background verification and heartbeats; duplicate running starts raise `RuntimeError`.
- `stop(timeout=None) -> bool` / `close()`: signal stop, interrupt retry waits and join. Returns false if a request is still in progress. Restart only once the old worker exits.
- `wait_until_connected(timeout=10) -> bool`: optional bounded wait, outside control loops.
- `status -> ConnectionStatus`: immutable snapshot with state, last device response and sanitized error text.
- `is_connected -> bool`: whether the last connectivity attempt succeeded. It is not a safety signal or a real-time guarantee of network reachability.

States: `stopped`, `connecting`, `connected`, `retrying`, `authentication_failed`, `failed`.

The background worker follows the server heartbeat interval. Network failures and HTTP 408/429/500/502/503/504 trigger bounded exponential backoff with jitter and re-verification. `Retry-After` supports seconds and HTTP dates, capped by `max_retry_after`. HTTP 401/403 stops the worker rather than repeatedly submitting rejected credentials. Generate/rotate a credential in the dashboard, stop the old client and create a new client with the replacement. Other HTTP errors and invalid/oversized responses stop the worker; inspect `status` before restarting.

The three-second default timeout is a socket timeout, not a hard total deadline against a peer that continuously trickles bytes. Shutdown cannot cancel an in-flight standard-library HTTP operation; its join budget defaults to timeout + one second and the worker is a daemon. Never wait for shutdown in a safety-critical control loop. No samples or robot commands are queued, persisted, replayed or sent.

## Robotics integration

The worker accesses no robot hardware or simulator objects. Start it beside an existing Python controller and keep local control independent of connectivity. See `examples/webots_controller.py` and `examples/background.py`. ROS, Gazebo, Isaac Sim and other Python runtimes can use the same pattern; native adapters are not included or claimed tested. Webots must use a Python interpreter where this package is installed.

SDK v0.1.0 does not implement telemetry ingestion, tables, streams, recording policies, experiences, storage, datasets, managed processing, billing or deployments.

## Development

From this SDK directory:

```bash
python -m venv .venv
.venv/bin/python -m pip install -e '.[dev]'
.venv/bin/python -m pytest
.venv/bin/ruff check .
.venv/bin/mypy src
.venv/bin/python -m build
.venv/bin/python -m twine check dist/*
```

The included CI workflow runs after this directory is exported as the root of its own repository. The workflow tests Python 3.10–3.14; local results are recorded in `RELEASE.md` and are not a claim that every matrix version has run locally.

## License and contribution

Apache License 2.0 applies to this SDK directory only. It does not license the surrounding platform repository. Report security issues privately to the SDK maintainer; do not include credentials in issues, logs or screenshots. Contributions should include focused tests and pass the checks above.
