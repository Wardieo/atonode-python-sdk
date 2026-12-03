"""Optional real Webots smoke test: python tests/webots_smoke.py.

Requires Webots R2025a, xvfb-run and Python 3.10+ in Webots. Uses a local
HTTP fixture and synthetic credential, never the production API or database.
"""

import json
import os
import subprocess
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

root = Path(tempfile.mkdtemp(prefix="exprts-sdk-webots-"))
(root / "worlds").mkdir()
(root / "controllers/sdk_smoke").mkdir(parents=True)
(root / "worlds/sdk.wbt").write_text("""#VRML_SIM R2025a utf8
WorldInfo { basicTimeStep 32 }
Viewpoint { position 0 0 3 }
Robot { controller "sdk_smoke" supervisor TRUE }
""")
(root / "controllers/sdk_smoke/sdk_smoke.py").write_text("""import json,time,os
from controller import Supervisor
from atonode import AtonodeClient
robot=Supervisor()
client=AtonodeClient(integration="webots",max_backoff=.1,system_telemetry=False).start()
start=time.monotonic(); steps=0; offline_steps=0; states=set()
while robot.step(32)!=-1 and time.monotonic()-start<6:
    steps+=1; states.add(client.status.state.value)
    if not client.is_connected: offline_steps+=1
stopped=client.stop()
with open(os.environ["SDK_SMOKE_RESULT"],"w") as f:
    json.dump(dict(steps=steps,offline_steps=offline_steps,states=sorted(states),stopped=stopped),f)
robot.simulationQuit(0)
""")
counts = {"verify": 0, "heartbeat": 0}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.reply("verify")

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        self.reply("heartbeat")

    def reply(self, op):
        counts[op] += 1
        status = (
            503
            if (op == "verify" and counts[op] == 1) or (op == "heartbeat" and counts[op] == 2)
            else 401
            if op == "heartbeat" and counts[op] >= 4
            else 200
        )
        body = json.dumps(
            {
                "data": dict(
                    authenticated=True,
                    project_id="00000000-0000-4000-8000-000000000001",
                    robot_id="00000000-0000-4000-8000-000000000002",
                    heartbeat_interval_seconds=1,
                    heartbeat_timeout_seconds=3,
                    server_time="2026-12-01T00:00:00Z",
                    last_heartbeat_at=None,
                )
            }
        ).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
threading.Thread(target=server.serve_forever, daemon=True).start()
env = dict(
    os.environ,
    ATONODE_API_URL=f"http://127.0.0.1:{server.server_port}",
    ATONODE_DEVICE_TOKEN="atonode_dev_" + "a" * 24 + "_" + "b" * 43,
    PYTHONPATH=str(Path(__file__).resolve().parents[1] / "src"),
    SDK_SMOKE_RESULT=str(root / "result.json"),
    LIBGL_ALWAYS_SOFTWARE="1",
)
try:
    result = subprocess.run(
        [
            "xvfb-run",
            "-a",
            "webots",
            "--batch",
            "--mode=fast",
            "--no-rendering",
            str(root / "worlds/sdk.wbt"),
        ],
        env=env,
        capture_output=True,
        timeout=40,
    )
    if not (root / "result.json").exists():
        print(result.stdout.decode()[-1500:])
        print(result.stderr.decode()[-1500:])
        raise RuntimeError("No Webots result")
    data = json.loads((root / "result.json").read_text())
    data["requests"] = counts
    assert data["steps"] > 10 and data["offline_steps"] > 0 and data["stopped"], data
    assert {"connected", "retrying", "authentication_failed"} <= set(data["states"]), data
    assert counts["verify"] >= 3 and counts["heartbeat"] == 4, data
    print(json.dumps(data))
finally:
    server.shutdown()
    server.server_close()
