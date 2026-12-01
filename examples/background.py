"""Run with credentials in the environment; Ctrl-C stops this connectivity demo."""

import threading

from exprts_ai import ExprtsClient

if __name__ == "__main__":
    try:
        with ExprtsClient(integration="python-demo"):
            threading.Event().wait()  # Replace with your independent application loop.
    except KeyboardInterrupt:
        pass
