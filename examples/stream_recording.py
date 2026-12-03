"""Run outside a robot control loop with a continuous stream containing angle:number.

Set ATONODE_API_URL, ATONODE_DEVICE_TOKEN and ATONODE_STREAM_ID. Stop with Ctrl+C.
Uses the Atonode 0.4.0 candidate; install the reviewed wheel until publication.
"""

import math
import os
import time
from datetime import datetime, timezone

from atonode import AtonodeClient


def main():
    with AtonodeClient() as client:
        with client.recorder(
            os.environ["ATONODE_STREAM_ID"], calibration={"version": "simulation-1"}
        ) as recorder:
            sequence = 0
            try:
                while True:
                    recorder.record(
                        {"angle": math.sin(sequence / 10)},
                        timestamp=datetime.now(timezone.utc),
                        sequence=sequence,
                    )
                    sequence += 1
                    time.sleep(0.1)
            except KeyboardInterrupt:
                pass
        print("Sent samples:", recorder.sent_samples, "Dropped samples:", recorder.dropped_samples)


if __name__ == "__main__":
    main()
