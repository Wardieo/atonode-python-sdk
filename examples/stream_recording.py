"""Run outside a robot control loop with a continuous stream containing angle:number.

Set EXPRTS_API_URL, EXPRTS_DEVICE_TOKEN and EXPRTS_STREAM_ID. Stop with Ctrl+C.
The local 0.2.0.dev1 SDK source is required; PyPI 0.1.0 has no recorder API.
"""

import math
import os
import time
from datetime import datetime, timezone

from exprts_ai import ExprtsClient


def main():
    with ExprtsClient() as client:
        with client.recorder(
            os.environ["EXPRTS_STREAM_ID"], calibration={"version": "simulation-1"}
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
