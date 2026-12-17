"""Reload authentication and limits without breaking an in-flight SSE request."""
import os
import signal
import sys
import tempfile
import threading
from contextlib import ExitStack
from pathlib import Path

from control_test import run_process, wait_for
from integration import ROUTE, request
from mock_server import ModelServer


def status(key):
    with request({}, key) as response:
        response.read()
        return response.status


def main():
    with ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        model = stack.enter_context(ModelServer())
        threading.Thread(target=model.serve_forever, daemon=True).start()
        stack.callback(model.shutdown)
        stack.callback(model.release.set)
        table, secret, log = root / "apps", root / "key", root / "events"
        table.write_text("A chat 2 4 0 0\nB batch 1 2 0 0\n")
        secret.write_text("before")
        env = dict(os.environ, FG_APPS_FILE=str(table), FG_APP_A_KEY_FILE=str(secret),
                   FG_APP_B_KEY="batch", FG_APP_C_KEY="new", FG_UPSTREAM_KEY="mock-upstream",
                   FG_QUEUE_TIMEOUT_MS="300", NO_PROXY="127.0.0.1",
                   FG_UPSTREAM=f"http://127.0.0.1:{model.server_port}{ROUTE}")
        proc = run_process(stack, [sys.argv[1]], env=env, stderr=stack.enter_context(log.open("w")))
        wait_for(lambda: status("before") == 200)
        with request({"stream": True}, "before") as stream:
            assert stream.read(13) == b"data: hello\n\n"
            table.write_text("C chat 2 4 0 0\nA chat 1 4 0 0\n")
            secret.write_text("after")
            proc.send_signal(signal.SIGHUP)
            wait_for(lambda: "application update applied" in log.read_text())
            assert status("before") == 401 and status("batch") == 401
            assert status("new") == 200
            assert status("after") == 504, "active slot was lost on reordered update"
            secret.write_text("new")
            proc.send_signal(signal.SIGHUP)
            wait_for(lambda: "application update rejected" in log.read_text())
            model.release.set()
            assert stream.read() == b"data: [DONE]\n\n"
            assert status("after") == 200 and status("new") == 200


if __name__ == "__main__":
    main()
