# SDK v0.1.0 release preparation

Prepared for local review. Public repository creation and PyPI upload are intentionally pending the owner's chosen destination. Keep the main platform repository private.

1. Export **only this directory** to a new repository root; never change the main repository's visibility. Include README, LICENSE, source, tests, examples, pyproject.toml and `.github/workflows/ci.yml`. Exclude `.venv`, caches, build outputs, credentials and `.env` files.
2. Run CI on supported Python versions and record actual Webots acceptance before claiming that runtime tested for this SDK. The older standalone REST example's manual acceptance does not certify this package.
3. Build from the SDK root with `python -m build`; validate with `python -m twine check dist/*`. Inspect wheel and source archive member lists and contents for secrets and platform files.
4. Install the wheel into a clean environment with `pip install --no-deps /path/to/wheel.whl`; import `exprts_ai` outside the source tree. Repeat by building/installing from the source archive.
5. Confirm PyPI ownership/name availability immediately before publishing. An available name is not reserved. Configure the chosen separate repository's release identity and PyPI Trusted Publishing or a securely stored scoped upload credential.
6. Publish only the reviewed v0.1.0 artifacts to the intended index, tag the SDK repository and verify `pip install exprts-ai==0.1.0` in a clean environment. Do not commit upload tokens or place them in shell history.

No publishing workflow is enabled automatically. Release completion stays unchecked in the platform roadmap until the separate repository, public documentation and actual PyPI installation are verified.

## Local verification — 2026-12-01

- Python 3.12.3: 61 tests passed, Ruff passed, strict mypy passed.
- Wheel and source archive built; Twine metadata checks passed; both installed into separate clean virtual environments without runtime dependencies. Import and package license metadata verified outside the source checkout.
- Reviewed archive member lists and scanned contents for credentials/private keys; no platform backend/frontend or environment files included.
- Real Webots R2025a under Xvfb with software rendering: 135,144 simulation steps in the six-second controller window; 89,118 steps while disconnected. Observed connecting, connected, retrying and authentication_failed; three verify requests, four heartbeats, and clean worker shutdown. A local synthetic HTTP fixture injected 503 failures and 401 rejection. This proves runtime integration with this SDK; it does not certify production API, physical hardware, other simulators or all supported Python versions.
- Reproduce the optional simulator check from the SDK root: `python tests/webots_smoke.py` (requires Webots and xvfb-run).

The SDK is ready for a separate public-repository review. It has not been uploaded to PyPI.
