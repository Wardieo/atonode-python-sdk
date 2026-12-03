"""Replay JSON-lines observations through a bounded persistent recorder.

Run in a collection process, not the robot's primary control loop. Set ATONODE_API_URL,
ATONODE_DEVICE_TOKEN, ATONODE_STREAM_ID and ATONODE_BUFFER_SCOPE (nonsecret stable
origin/project/robot identity). Optional ATONODE_RESOURCE_JSON points to a previously
retrieved stream configuration for offline startup. Each stdin line must contain values,
ISO timestamp and sequence from the original observation. Never retag old cached data.
"""

import json
import os
import sys
from datetime import datetime
from pathlib import Path

from atonode import AtonodeClient, OfflineBuffer


def main():
    cached_path = os.environ.get("ATONODE_RESOURCE_JSON")
    resource = json.loads(Path(cached_path).read_text()) if cached_path else None
    # A cached resource is the dictionary returned by client.get_stream(STREAM_ID).
    with AtonodeClient() as client:
        buffer = OfflineBuffer(
            os.environ.get("ATONODE_BUFFER_DIR", "./robot-buffer"),
            scope=os.environ["ATONODE_BUFFER_SCOPE"],
            max_bytes=64 * 1024 * 1024,
            max_attempts=10,
            sync_interval_seconds=0.5,
        )
        try:
            buffer.start(client, report_interval_seconds=30)
            with client.recorder(
                os.environ["ATONODE_STREAM_ID"], resource=resource, offline_buffer=buffer
            ) as recorder:
                for line in sys.stdin:
                    observation = json.loads(line)
                    accepted = recorder.record(
                        observation["values"],
                        timestamp=datetime.fromisoformat(observation["timestamp"]),
                        sequence=observation["sequence"],
                    )
                    if not accepted:
                        print(
                            "Observation not accepted; inspect policy/buffer counters",
                            file=sys.stderr,
                        )
            print(buffer.status())
        finally:
            # Recorder closes first; unacknowledged jobs survive process restarts.
            buffer.close()


if __name__ == "__main__":
    main()
