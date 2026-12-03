# Atonode Python SDK

Python 3.10–3.14 · Apache-2.0 · no runtime dependencies · typed public API.

**Published:** `atonode_sdk==0.3.1`. **Release candidate:** `0.4.0` (not published).
[PyPI](https://pypi.org/project/atonode_sdk/) ·
[Source](https://github.com/Wardieo/atonode-python-sdk) ·
[Release notes](RELEASE.md).

The 0.4.0 candidate adds recording policy protocol 2, bounded synchronization recovery
and optional SDK-host telemetry. Deploy the matching backend through migration 0025
before using these additions. Install its reviewed wheel until it is published:

```bash
python -m pip install /path/to/atonode_sdk-0.4.0-py3-none-any.whl
# Available now from PyPI, without the candidate additions:
python -m pip install --upgrade atonode_sdk==0.3.1
# After the 0.4.0 release is published:
python -m pip install --upgrade atonode_sdk==0.4.0
python -c 'from atonode import __version__; print(__version__)'
```

Use the Python interpreter that runs your robot controller. Do not install `exprts-ai`
and `atonode_sdk` together: they share a legacy module. Use a clean environment to migrate.

## Quick start

Register your robot and save its **device credential** privately. A project API key
cannot authenticate a robot. Use your operator's API origin; the default origin is
`https://api.atonode.com`. Local development uses `http://localhost:8000`.

```bash
export ATONODE_API_URL=http://localhost:8000
read -rs -p 'Device credential: ' ATONODE_DEVICE_TOKEN
export ATONODE_DEVICE_TOKEN
```

```python
from atonode import AtonodeClient

with AtonodeClient(integration="custom") as client:
    run_local_robot_application()  # Keep your existing local control loop.
```

Entering the context starts background verification and heartbeats. It does not move
robots, capture cameras or automatically record arbitrary sensor data. In 0.4.0 it also
collects supported SDK-host measurements; pass `system_telemetry=False` to opt out locally.
The project telemetry configuration can disable collection or individual fields.

Explicit connection arguments override `ATONODE_API_URL` / `ATONODE_DEVICE_TOKEN`, then
legacy `EXPRTS_*` equivalents. An explicitly empty new variable never falls back to a
legacy credential. Origins cannot contain `/v1`, credentials, queries or fragments.
HTTP is allowed only on loopback; TLS verification stays enabled. Redirects and ambient
HTTP proxies are disabled. Never put credentials in code, logs, screenshots or Git.

## Webots and physical robots

See [Webots](examples/webots_controller.py), [background connection](examples/background.py)
and [stream recording](examples/stream_recording.py). Configure Webots to run the interpreter
where the SDK is installed. Call simulator/hardware APIs only from their required controller
thread; the SDK worker never touches hardware. Native ROS/Gazebo/Isaac adapters and physical
fleet acceptance are not claimed. Integrate a physical robot through its existing Python
controller, preserving independent operation during network failure.

## Connectivity reference

- `AtonodeClient(api_url=None, device_token=None, timeout=3, max_backoff=30,
  max_retry_after=300, integration="python", runtime=None, system_telemetry=True)`.
- `verify()`, `heartbeat()`, `connect()`: blocking single operations, outside control loops.
- `start()`: asynchronous connection worker; duplicate starts raise `RuntimeError`.
- `stop(timeout=None)` / `close()`: bounded worker shutdown, return false if still running.
- `status`, `is_connected`: last observed connectivity, not a safety signal.
- `wait_until_connected(timeout=10)`: optional blocking wait outside critical control code.
- `set_location(latitude, longitude, source="gps")`: cached GPS/configured fix sent in
  heartbeats. `set_location(None)` stops reporting. Connectivity does not infer location.

States: stopped, connecting, connected, retrying, authentication_failed, failed.
See actual `ConnectionState` definitions for all lifecycle states. Retryable transport/HTTP
failures use backoff and jitter. Credential rejection stops the worker. Rotate credentials
through the dashboard; never change their prefixes manually. Socket timeouts are not hard
end-to-end deadlines. Shutdown cannot interrupt an in-flight standard-library HTTP request.

## Structured records and timestamped streams

Use `ProjectDataClient` on a trusted server with explicit `api_url`, `project_id` and
`api_key`; it does not read project credentials implicitly. Methods include `resources(kind="table")`,
`insert(table_id, values, schema_version=1)`, `records(table_id)` and `samples(stream_id, ...)`.
Resource identifiers must be actual UUIDs, and values must match the configured schema.

Create/assign a stream and enable its recording policy before collecting samples.
New streams are disabled by default. `get_stream()` and recorder construction may make
blocking configuration requests: initialize them outside safety-critical loops.

```python
from datetime import datetime, timezone
from atonode import AtonodeClient

with AtonodeClient() as client:
    with client.recorder(STREAM_ID) as recorder:
        # Inside your existing sampling loop; values must match the real schema.
        recorder.record(values, timestamp=datetime.now(timezone.utc), sequence=sequence)
```

`record()` queues locally without HTTP. Background batching respects the effective policy.
Inspect `sent_samples`, `dropped_samples` and `failed_batches`. Modes include continuous,
interval, episode, event, on-demand and live-only. Episode mode uses `begin_episode()` /
`end_episode()`; event/on-demand collection uses `trigger()`. Live-only data is not durable.

### Recording policy protocol 2 — 0.4.0 candidate

Named `recorder.trigger(event="impact")` matches configured application events. Pre/post
windows, cooldowns, rolling byte/time/sample bounds and batch caps are enforced locally.
Device reports distinguish acknowledged/applied/rejected configuration versions; a cloud
save does not mean the robot applied it. Existing recorders do not hot-reload. Drain and
safely recreate them for new policies. Never retag queued historical measurements.

## Offline-first synchronization

See [offline recording example](examples/offline_recording.py). `OfflineBuffer` stores bounded
SQLite metadata and immutable file snapshots. Use one consumer per directory, a stable
nonsecret origin/project/robot scope and the same directory across restarts.

```python
from atonode import OfflineBuffer

buffer = OfflineBuffer(
    "./robot-buffer", scope="deployment/project/robot", max_bytes=64 * 1024 * 1024,
    max_attempts=10, sync_interval_seconds=0.5,  # 0.4.0 candidate
)
buffer.start(client, report_interval_seconds=30)
# Pass offline_buffer=buffer to client.recorder(...).
# Close recorders before buffer.close(), then close the client.
```

The single worker paces recovery; retryable failures back off with jitter. Permanent failures
block immediately; the candidate also enforces an automatic attempt budget. After resolving
the cause, `retry(job_id)` starts a new budget cycle with the original idempotency key.
`sync_once()` is blocking and caller-scheduled. `discard(job_id)` destroys local pending data:
confirm independently because it may be the only copy. No remote queue controls are provided.

Acknowledgment is required before local cleanup. Retry keys, original timestamps, schema
versions, checksums and multipart recovery are preserved. Overflow defaults to rejecting new
data; optional `drop_oldest` is intentionally lossy. Local disk is bounded, not unlimited or
a delivery guarantee. OS file permissions protect the buffer; device disk encryption remains
an operator responsibility. Compact reports contain bounded metadata, never payloads or paths.
An offline robot's queue is only last-reported, not live. Reports keep at most 25 attempt events
from a bounded 100-event local ring, not an exhaustive delivery ledger.

## Automatic and custom telemetry — 0.4.0 candidate

`start()` samples supported Linux CPU/memory and available battery/thermal interfaces on the
SDK computer. Missing hardware is omitted; CPU needs two counter samples. A Webots host's
battery is not the simulated robot's battery. Reports identify `measurement_source="sdk_host"`.
Project settings control interval, enabled fields and future retention; local opt-out takes
precedence. Measurements reuse normal authenticated streams and quotas. No process lists,
hostnames or credentials are collected. Custom telemetry uses schema-defined streams; map
numeric fields and explicit thresholds in Telemetry. Unit labels do not convert values.

## Experiences and large files

`ProjectExperienceClient` provides task/episode creation, event append, completion, exports
and bounded downloads. Device clients provide `get_task`, `create_episode`, `append_events`
and `complete_episode` for the authenticated robot. All are blocking: use a collection worker.
Capture camera/depth/video yourself; the SDK does not invent sensor data or outcomes.

`ProjectStorageClient.upload_file(path, idempotency_key=..., content_type=...)` reuses bounded
multipart transfers and size/SHA-256 verification. Persist the same key across retries.
`download_file(file_id, destination, max_bytes=...)` verifies integrity before replacing the
file. Project keys stay on trusted servers; signed upload URLs receive no bearer key.
Use `OfflineBuffer.enqueue_file()` for a bounded retained local snapshot. Only reference a
file in an episode after verification. Browser MP4 playback depends on the actual codec.

Project clients require explicit scopes: `tasks`, `episodes`, `storage`, `telemetry`, etc.
Denied/archived projects and exceeded allowances remain enforced by the backend. Open the
completed episode in Experiences for original media, synchronized source times and outcomes.

## Realtime and optional data export

`ProjectRealtimeClient.events(topics, stream_ids=..., stop=...)` provides authenticated cursor
subscriptions; retain cursors, deduplicate sequences and inspect `diagnostics` for replay gaps.
Realtime does not automatically enter a persistent queue.

`ProjectDatasetClient` / `ProjectPipelineClient` support authorized manifests, immutable
versions, bounded raw downloads and external pipeline lineage. Format declarations do not
convert training data or start training. Hidden dashboard navigation is not restored by SDK
availability. Download defaults and explicit `max_bytes` limits still apply.

## Errors and troubleshooting

- `ConfigurationError`: invalid local origin, credential format or parameter bounds.
- `AuthenticationError`: rejected credentials; inspect registration, expiry and revocation.
- `TransportError`: network/TLS failure; inspect connectivity and retry state.
- `ProtocolError`: unexpected/oversized response; check backend compatibility.
- `APIError.status_code` / `.retryable` / `.retry_after`: sanitized HTTP failure metadata.
  401/403: fix access. 409: inspect conflict. 413/422: fix size/schema. 429: respect backoff.
  Storage/ingestion quota failures require capacity/allowance changes, not endless retries.

Methods redact credentials and server bodies from SDK errors. Never paste tokens into issues.
If an import/version is wrong, check the exact robot interpreter with `python -m pip show
atonode_sdk`. Upgrade before rotating credentials. For 0.4.0 use the reviewed candidate wheel
until its release is confirmed on PyPI. Do not assume pushing source publishes a package.

## Development and release

```bash
python -m venv .venv
.venv/bin/python -m pip install -e '.[dev]'
.venv/bin/ruff check .
.venv/bin/ruff format --check src
.venv/bin/mypy src
.venv/bin/python -m pytest
.venv/bin/python -m build
.venv/bin/python -m twine check dist/*
```

CI tests Python 3.10–3.14. A **published GitHub Release**, not a normal push, triggers
`publish.yml`. Its `vVERSION` tag must match package metadata. The `pypi` environment and
PyPI Trusted Publisher must point to this repository/workflow; do not commit upload tokens.
Only reviewed SDK source belongs in the public repository. [RELEASE.md](RELEASE.md) records
actual validation and remaining publication steps. Apache-2.0 covers this SDK, not the private
platform. No vendored third-party runtime dependency is included. Legacy `exprts_ai` imports
remain available for compatibility; new applications use `from atonode import AtonodeClient`.
