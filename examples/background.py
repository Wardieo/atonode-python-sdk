"""Run with credentials in the environment; Ctrl-C stops this connectivity demo."""

import threading

from atonode import AtonodeClient

if __name__ == "__main__":
    try:
        with AtonodeClient(integration="python-demo"):
            threading.Event().wait()  # Replace with your independent application loop.
    except KeyboardInterrupt:
        pass
