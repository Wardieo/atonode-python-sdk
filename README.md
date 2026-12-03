> Atonode 0.3.1 is prepared locally and has not been published. Install this checkout with `python -m pip install ./packages/python-sdk` from the platform root. After publication, the distribution name will be `atonode_sdk`. Existing `exprts-ai` releases remain available under their original name.

# Atonode Python SDK

SDK v0.3.1 (unpublished), for Python 3.10+. Distribution: **atonode_sdk**. Import: **atonode**. No runtime dependencies.

Previous releases are published on [PyPI](https://pypi.org/project/exprts-ai/0.2.0/). Source and quick-start documentation: [Wardieo/exprts-python-sdk](https://github.com/Wardieo/exprts-python-sdk).

## SDK 0.2.0 release

Version 0.2.0 adds project tables, streams and recording policies, verified storage transfers, episodes, durable offline buffers, realtime subscriptions, datasets and external pipeline clients. Those capabilities were published as `exprts-ai==0.2.0`. The new Atonode distribution is not published yet; use the local installation above.

## Quick start

Register a robot in the customer dashboard and generate its **device credential**. A project API key cannot authenticate a device. Identity is determined by the server; do not supply robot or project IDs.

```bash
python -m pip install ./packages/python-sdk
export ATONODE_API_URL=https://api.atonode.com
read -rs -p 'Device credential: ' ATONODE_DEVICE_TOKEN
export ATONODE_DEVICE_TOKEN
```

Use your actual API origin. HTTP is allowed only for `localhost`, `127.0.0.1` and `::1` development. URLs must not include `/v1`, credentials, a query, or a fragment. TLS certificate verification stays enabled; redirects and ambient HTTP proxies are disabled.

```python
from atonode import AtonodeClient

with AtonodeClient(integration="custom") as client:
    # start() / entering the context launches a background thread immediately.
    # Put the existing robot application's loop here; do not wait on cloud access.
    run_local_robot_application()
```

For a blocking connectivity check outside a control loop:

```python
from atonode import AtonodeClient, AtonodeError

client = AtonodeClient()  # Reads ATONODE_API_URL and ATONODE_DEVICE_TOKEN.
try:
    info = client.connect()  # GET /v1/device/verify, POST /v1/device/heartbeat.
    print(info.robot_id, info.heartbeat_interval_seconds)
except AtonodeError as error:
    print(error)  # SDK error text excludes request credentials and server bodies.
finally:
    client.close()
```

For local development, install a checkout with `python -m pip install /path/to/python-sdk`.

## API

- `AtonodeClient(api_url=None, device_token=None, timeout=3, max_backoff=30, max_retry_after=300, integration="python", runtime=None)`: explicit arguments override environment variables. Default origin is `https://api.atonode.com`; no connection occurs during initialization.
- `verify() -> DeviceInfo`: blocking credential check, no retries. Does not record a heartbeat.
- `heartbeat() -> DeviceInfo`: blocking single heartbeat, no retries.
- `connect() -> DeviceInfo`: blocking verify followed by heartbeat, no retries.
- `start() -> AtonodeClient`: background verification and heartbeats; duplicate running starts raise `RuntimeError`.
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

## Tables and stream recording (0.2.0)

PyPI `0.2.0` includes these APIs; the older `0.1.0` remains connectivity-only. APIs include `AtonodeClient.get_stream()`, `ingest_stream()`, `recorder()` and `ProjectDataClient` for typed table CRUD/history queries. Use the local Atonode installation above for the examples below. Recording is bounded and in memory, with dropped-sample counters; the later development extension also supports persistent historical synchronization through OfflineBuffer. Configure recorders outside safety-critical control loops.


## Experiences and storage (0.2.0)

Version `0.2.0` also provides `ProjectExperienceClient` (tasks, episodes, original events and completion), `ProjectStorageClient` (verified multipart uploads and checksum-verified downloads), and robot-scoped `AtonodeClient.get_task`, `create_episode`, `append_events` and `complete_episode`. These are blocking methods: call from a separate collection worker, outside safety-critical control loops. The local development version now also includes `OfflineBuffer` for bounded persistent synchronization and `ProjectRealtimeClient` for authenticated cursor subscriptions. These additions are included in PyPI 0.2.0.

Use project clients only on trusted servers, with `tasks:read/write`, `episodes:read/write` and `storage:read/write` scopes as needed. Keep operation idempotency keys and source event sequences stable when retrying. Finalized episodes and original events cannot be edited. Raw camera/depth data uses verified storage files; telemetry links use persisted stream batch file IDs. Devices use their own credentials for episode collection and cannot impersonate another robot; project storage keys must stay on trusted backend services.

`upload_file(path, idempotency_key=..., content_type=...)` resumes the same reservation by re-uploading bounded parts. `download_file(file_id, destination, max_bytes=...)` streams to a temporary file and verifies size/SHA-256 before replacing the destination. Signed URLs receive no project bearer key. Install 0.2.0 or later for these features.


### Offline buffers and realtime (0.2.0)

`OfflineBuffer(directory, scope=..., max_bytes=..., stream_bytes=..., overflow="reject")`
provides SQLite-backed FIFO synchronization outside robot control loops. Use `start(client)`,
`status()`, `retry(job_id)` and `discard(job_id)`. A stable scope identifies the origin/project/robot,
never a credential. Reopen the same directory after a restart. Queue retries retain idempotency
keys and integrity hashes; terminal failures block the queue. `enqueue_file(path)` takes a bounded
immutable recording snapshot. StreamRecorder accepts `offline_buffer=` and a cached `resource=`
for startup without network access. Close the recorder before closing its buffer.

`ProjectRealtimeClient(...).events(topics, stream_ids=..., stop=...)` yields project-scoped
robot, episode-completion, file-completion or live-stream notifications. Keep cursors to resume,
deduplicate by sequence, and inspect `diagnostics` for replay gaps. Public browser applications
must use signed-in sessions rather than embedding project API keys.

### Datasets and pipelines (0.2.0)

Version 0.2.0 exports `ProjectDatasetClient` and `ProjectPipelineClient` for trusted server applications. They use project-scoped API keys, immutable dataset manifests, bounded raw downloads and existing verified Storage transfers. `ProjectExperienceClient.export_episodes()` and `.download_episodes()` retrieve original event metadata and associated files. These additions are not part of the published connectivity-only v0.1.0 release.

Dataset registration accepts selected completed episode IDs, verified imported files (roles: `data`, `annotation`, `evaluation`), observation/action field descriptions and an idempotency key. Download methods require a separately configured `ProjectStorageClient` with `storage:read`; default maximum total size is 1 GiB. Format declarations do not convert or validate third-party file formats. Webhook configuration requires `pipelines:write` and backend encryption configuration. Keep project API keys out of browser clients and robot control loops.

### Synchronization monitoring (development SDK)

The development SDK can report bounded queue metadata to the Synchronization workspace. This addition is not included in the published 0.2.0 package. Start the existing background worker with reporting enabled:

```python
buffer.start(client, report_interval_seconds=30)
```

Reporting is optional and uses existing device credentials. It sends queue summaries, up to 25 pending job descriptors and 25 acknowledgment receipts, without sample payloads, file contents or local paths. Report failures do not clear queued data. The dashboard displays the last reported state and marks reports stale after three minutes; it cannot inspect an offline robot’s current queue. Remote retry, pause and discard controls are not supported.

### Optional robot location (development SDK)

Supply a GPS fix or a configured deployment position before starting the client. No coordinates are inferred from connectivity. The development SDK includes the cached position in its existing background heartbeats:

```python
client.set_location(14.5995, 120.9842, source="configured")
client.start()
# GPS integration: client.set_location(latitude, longitude, source="gps")
# Stop reporting fixes: client.set_location(None)
```

The map retains the last reported location and server receipt timestamp when offline. Receipt time is not GPS measurement time. Reload the project overview to see updated positions. This API is not included in published SDK 0.2.0.

## Rename compatibility

New applications use `from atonode import AtonodeClient` and `AtonodeError`. Project clients and recorders are exported from `atonode` with their existing class names. The new distribution includes the legacy `exprts_ai` module; `AtonodeClient` and `ExprtsClient` refer to the same class, and `AtonodeError` and `ExprtsError` refer to the same exception type. Avoid installing both distributions in one environment because they contain the same legacy module. Use a clean environment when migrating.

Configuration priority is explicit constructor arguments, then `ATONODE_API_URL` / `ATONODE_DEVICE_TOKEN`, then their legacy `EXPRTS_*` equivalents. An explicitly empty new setting does not fall back to a legacy credential. The default API origin is `https://api.atonode.com`. Existing token formats and webhook headers remain unchanged.

Official SDK product: **Atonode Python SDK**. The new GitHub repository name is **`atonode-python-sdk`**. The existing source URL remains in use until the remote repository is renamed; local configuration does not rename the hosted repository. The future robot agent is **Atonode Agent**.

## Atonode credential prefixes

Newly issued project API keys use `atonode_sk_`; robot credentials use `atonode_dev_`. The local SDK accepts these and existing legacy credentials. Published SDK 0.3.0 does not accept the new prefixes: install this checkout until the next SDK release is published. Existing credentials remain valid; never edit a credential prefix manually because the entire credential is authenticated. Rotate credentials through the dashboard after upgrading clients to obtain the new prefixes.

## Upgrade robots for 0.3.1

Version 0.3.0 is published; 0.3.1 is prepared locally and adds Atonode-prefixed credential support. Until publication, install this checkout with the robot interpreter: `/absolute/path/to/my_project/.venv/bin/python -m pip install /absolute/path/to/atonode/packages/python-sdk`. After publication use `python -m pip install --upgrade atonode_sdk==0.3.1`. Verify with `python -c "from atonode import __version__; print(__version__)"`. Configure Webots to use that virtual environment's Python executable.

Set `ATONODE_API_URL=http://localhost:8000` for the local backend (use the operator's HTTPS origin for deployment), `ATONODE_DEVICE_TOKEN` for the robot credential and `ATONODE_API_KEY` for the camera example's project key. Project clients take `api_key` explicitly; they do not automatically read this setting. The camera example accepts `.atonode-local.json` in the Webots project root and falls back to the existing local configuration. Keep credentials private. Upgrade clients before rotating credentials; do not edit their prefixes manually.

## Unreleased: recording policy protocol 2

The working checkout adds bounded pre/post-event capture, named application events, cooldowns, rolling payload/time limits, policy batching and background device configuration reports. These additions are not yet a published SDK release. Install this checkout in your controller environment to test them.

```python
# Construct before your control loop; fetches the assigned cloud policy.
recorder = client.recorder(STREAM_ID)
try:
    # In your existing sensor loop, with increasing source timestamps/sequences:
    recorder.record(values, timestamp=captured_at, sequence=sequence)
    if application_detected_impact:
        accepted = recorder.trigger(event="impact")
finally:
    recorder.close()  # Bounded shutdown; optional OfflineBuffer preserves pending jobs.
```

Configure the matching event name and pre/post/cooldown limits in Recording Policies. Triggers do not run arbitrary cloud expressions. `record()` and `trigger()` perform no HTTP requests. Actual uploads and compact application reports run in the recorder worker. A successful cloud save does not imply device application. Existing recorders do not hot-reload: safely drain/recreate them to fetch another version. Do not retag old queued samples after a configuration/schema change.

Default rolling limits are 100 samples, 16 MiB serialized payload and 3,600 seconds; actual pre-history is also bounded by the trigger window. Oldest rolling observations are evicted. Pending upload queues remain separate. Device reports contain counts, byte usage, capacity, observed call frequency and timestamps, never sample payloads. Reports can be stale; they do not prove live robot connectivity. Explicit `batch_size` arguments may lower, but cannot exceed, the configured cloud cap.

See the platform's `docs/recording-policies.md` for protocol fields, bounds, delivery states and API contracts.


### Unreleased: synchronization reliability (Milestone 4)

The working checkout adds `OfflineBuffer(..., max_attempts=10,
sync_interval_seconds=0.5)`. The existing single background consumer paces sends after
reconnection and blocks a job when its automatic attempt budget is exhausted. Permanent
errors still block immediately. After resolving the cause, `buffer.retry(job_id)` starts
a new budget cycle while preserving cumulative attempts and original idempotency keys.
Caller-invoked `sync_once()` remains blocking and caller-scheduled.

Reports now include bounded attempt history, original payload bytes acknowledged,
pending records/files and available lifecycle timestamps. SDK call durations are not
network throughput or end-to-end delivery latency. The local ring retains 100 events,
reports at most 25, and is not exhaustive. Existing SQLite queues upgrade additively;
source timestamps, digests, quota checks, multipart recovery and atomic acknowledgment
cleanup remain intact. Deploy backend migration 0024 first, then install the checkout
and safely restart the worker. This is not a PyPI release. See
`docs/synchronization-workspace.md` in the application repository for APIs and limits.

### Unreleased: supported SDK-host telemetry (Milestone 5)

`AtonodeClient.start()` now collects supported Linux host CPU/memory and available battery/thermal
interfaces on its background worker, using the existing schema-validated stream batch API.
It identifies the monitored computer as `sdk_host`, including simulator hosts; missing measurements
are omitted rather than fabricated. Project Telemetry settings control collection intervals,
enabled fields, future retention and opt-out. Pass `system_telemetry=False` to disable locally.
Failures do not change heartbeat state. Deploy backend migration 0025 and install this checkout;
these additions have not been published. See application `docs/monitoring-alerts.md` for sources,
bounds, threshold semantics and configuration refresh behavior.
