# Atonode SDK 0.4.0 — release candidate

Status: prepared locally; not published or tagged. Latest published version: 0.3.1.

- Recording policy protocol 2: named triggers, pre/post windows, bounded rolling history,
  policy batch limits and background configuration acknowledgment/application reports.
- Synchronization: bounded automatic attempt budgets, paced recovery, restart-stable buffer
  identity, additive queue timestamps and bounded diagnostic attempt reports.
- Optional Linux SDK-host system telemetry, project configuration and local opt-out.
- Existing imports, device credentials, source timestamps, checksums, idempotency and
  quota-backed storage/ingestion remain in place. No remote robot controls were added.
- Requires the matching backend through migration 0025 for new capabilities. Recorders do
  not hot-reload; safely recreate them. Unsupported host measurements are omitted.

Release process: commit/push reviewed SDK-only changes, pass Python 3.10–3.14 CI, then publish
GitHub Release `v0.4.0` from that exact reviewed commit. The existing `publish.yml` builds and
publishes through PyPI Trusted Publishing after the `pypi` environment allows it. A normal
push only runs checks. Never upload a replacement for an existing immutable PyPI version.
Confirm the Trusted Publisher repository is `Wardieo/atonode-python-sdk`, workflow
`publish.yml`, environment `pypi`; local configuration cannot prove the remote grant exists.

Local source/wheel/source-archive checks and artifact hashes are recorded in the platform's
`release-artifacts/sdk/0.4.0/release-check.json` after successful validation. CI on this new
commit, public publication and fresh PyPI installation are separate pending steps. Tests use
synthetic endpoints; real robot/cloud acceptance is not implied.

## Historical release notes

The records below describe earlier candidates at their original validation dates. Statements
about billing restrictions or unpublished 0.3.1 are historical; 0.3.1 is now published and
GitHub Actions is working again.

## Unreleased Milestone 5 additions

Optional SDK-host CPU/memory and supported battery/thermal collection on the background client,
with server-configured fields, interval and future retention. Existing stream ingestion and
quotas apply. `system_telemetry=False` opts out locally. Unsupported hosts report no invented
measurements. Requires migration 0025; not published to PyPI.

## Unreleased Milestone 4 additions

OfflineBuffer now supports bounded attempt budgets and paced background recovery,
persistent buffer instance identities, additive SQLite timestamps and bounded attempt
observations. Device reports carry optional pending record/file totals, acknowledged
original payload bytes and local scheduling limits. Deploy application migration 0024
before installing this checkout on robots. These changes have not been published.

## Unreleased working-tree additions — Milestone 3

Recording policy protocol 2 adds bounded named triggers, pre/post windows, cooldowns, rolling byte/time limits, configurable batching and background configuration acknowledgment/application reports. Existing recorder instances do not hot-reload. No PyPI upload, version tag or release publication has been performed for these additions. Run the SDK release checks and fresh installation acceptance before publishing a new version.

# Atonode Python SDK 0.3.1 release preparation

Status: prepared locally, not published. Distribution: `atonode_sdk`; import: `atonode`. Repository: https://github.com/Wardieo/atonode-python-sdk.

- Accept `atonode_dev_` robot credentials and `atonode_sk_` project API keys.
- Preserve existing credentials and reject credential material in client metadata.
- Report SDK version 0.3.1 in device metadata and HTTP User-Agent.
- Upgrade robot virtual environments before rotating credentials. See README upgrade instructions.

Push reviewed SDK changes, wait for supported Python CI jobs, then publish GitHub release `v0.3.1` to trigger `publish.yml`. Verify a fresh PyPI installation and real robot authentication, heartbeat and upload before marking acceptance complete. Historical records follow.

# SDK v0.1.0 release preparation

Released on 2026-12-01 through local Twine upload. Repository: https://github.com/Wardieo/exprts-python-sdk. PyPI: https://pypi.org/project/exprts-ai/0.1.0/. Keep the main platform repository private. The steps below remain a checklist for future releases.

1. Export **only this directory** to a new repository root; never change the main repository's visibility. Include README, LICENSE, source, tests, examples, pyproject.toml and `.github/workflows/ci.yml`. Exclude `.venv`, caches, build outputs, credentials and `.env` files.
2. Run CI on supported Python versions and record actual Webots acceptance before claiming that runtime tested for this SDK. The older standalone REST example's manual acceptance does not certify this package.
3. Build from the SDK root with `python -m build`; validate with `python -m twine check dist/*`. Inspect wheel and source archive member lists and contents for secrets and platform files.
4. Install the wheel into a clean environment with `pip install --no-deps /path/to/wheel.whl`; import `exprts_ai` outside the source tree. Repeat by building/installing from the source archive.
5. Confirm PyPI ownership/name availability immediately before publishing. An available name is not reserved. Configure the chosen separate repository's release identity and PyPI Trusted Publishing or a securely stored scoped upload credential.
6. Publish only the reviewed v0.1.0 artifacts to the intended index, tag the SDK repository and verify `pip install exprts-ai==0.1.0` in a clean environment. Do not commit upload tokens or place them in shell history.

A publishing workflow now exists in the public repository. GitHub-hosted checks and automated publication remain blocked by the account billing restriction; local release validation was used instead.

## Local verification — 2026-12-01

- Python 3.12.3: 61 tests passed, Ruff passed, strict mypy passed.
- Wheel and source archive built; Twine metadata checks passed; both installed into separate clean virtual environments without runtime dependencies. Import and package license metadata verified outside the source checkout.
- Reviewed archive member lists and scanned contents for credentials/private keys; no platform backend/frontend or environment files included.
- Real Webots R2025a under Xvfb with software rendering: 135,144 simulation steps in the six-second controller window; 89,118 steps while disconnected. Observed connecting, connected, retrying and authentication_failed; three verify requests, four heartbeats, and clean worker shutdown. A local synthetic HTTP fixture injected 503 failures and 401 rejection. This proves runtime integration with this SDK; it does not certify production API, physical hardware, other simulators or all supported Python versions.
- Reproduce the optional simulator check from the SDK root: `python tests/webots_smoke.py` (requires Webots and xvfb-run).

Public source and quick-start documentation are available. v0.1.0 has been uploaded to PyPI. A fresh isolated environment installed `exprts-ai==0.1.0` from https://pypi.org/simple with the cache disabled; import and version checks passed outside the source tree. Revoke the temporary account-wide upload token after publication.

## Next development version: 0.2.0.dev1

Phases 8–11 add local stream policies/recording, project table APIs, experience collection, resumable verified uploads, durable offline buffers and authenticated realtime cursor subscriptions. This version has not been published or pushed to the public SDK repository. Review the SDK-only changes, test against the migrated backend, sync the separate SDK repository, and complete release checks before publishing. Do not upload replacement 0.1.0 files.


Phase 10–11 local checks: SQLite restart/lost-ack recovery, overflow and integrity handling,
immutable file snapshots, multipart resume and subscription cursor recovery passed on Python 3.12.
Live Webots/R2 interruption acceptance and the public CI matrix remain release checks.


## Phase 15–16 release-gate audit — 2026-12-02

- Local extension runtime suite: 85 tests passed on Python 3.12. Ruff import/format failures were corrected and Ruff now passes.
- Strict mypy passes across all 14 source modules. Service methods now declare identifiers, JSON envelopes, paths, recorder queues, worker state and capability protocols. JSON transports reject non-object responses; four regression cases cover those boundaries. Strict checking remains enabled.
- Wheel and source archive for `0.2.0.dev1` built in isolation; Twine metadata checks and private-path/credential pattern review passed. Artifacts are local, not uploaded. Pattern review does not replace manual secret/license review.
- Real Webots smoke with local synthetic HTTP fixture passed: 129,800 simulation steps, 91,600 while disconnected, connected/retrying/authentication_failed states, three verifies, four heartbeats and clean stop.
- Platform release validation separately passed opt-in R2 storage and Parquet tests using disposable projects; these do not certify every SDK/customer workflow or production deployment.
- PyPI remains `0.1.0`. Review SDK-only source/artifacts, commit/publish the separate SDK source, update the platform gitlink, rerun public CI and choose a reviewed extension release version before publishing. Never include the private platform repository.

## Prepared release 0.2.0 — not uploaded

Replaces the development version with a publishable 0.2.0 candidate. SDK version metadata, device client metadata and HTTP User-Agent agree. PyPI 0.1.0 stays unchanged. GitHub Actions is blocked by account billing; local source and isolated installed-wheel checks are used, with only the tested interpreter certified. Public CI should be rerun after billing recovery.

## Publication verified — 2026-12-02

Version 0.2.0 is published on PyPI. Both public distribution SHA-256 hashes match the reviewed local artifacts. A clean PyPI installation and public client imports were verified separately. Historical candidate notes above describe pre-publication evidence. GitHub Actions and untested interpreter versions remain separate checks. README changes after publication apply to source documentation; published artifacts are immutable.
