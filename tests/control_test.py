"""Real TCP integration between the controller, gateway and two model replicas."""
import json
import os
import socket
import subprocess
import sys
import threading
import time
from contextlib import ExitStack
from pathlib import Path
import tempfile

from integration import GATEWAY, ROUTE, request
from mock_server import ModelServer

CONTROLLER = sys.argv.pop(1)


def run_process(stack, argv, **kwargs):
    proc = subprocess.Popen(argv, **kwargs)
    stack.callback(proc.wait, timeout=5)
    stack.callback(proc.terminate)
    return proc


def wait_for(action, timeout=8):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if action():
                return
        except ConnectionRefusedError:
            pass
        time.sleep(0.05)
    raise TimeoutError("control-plane state did not converge")


def get_replica():
    with request({}) as response:
        assert response.status == 200, response.status
        return json.load(response)["replica"]


def start_model(stack):
    server = ModelServer()
    stack.callback(server.server_close)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    stack.callback(server.shutdown)
    return server.server_port


def unused_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def main():
    with ExitStack() as stack:
        logs = Path(stack.enter_context(tempfile.TemporaryDirectory())) / "controller.log"
        record = stack.enter_context(logs.open("w"))
        first, second = start_model(stack), start_model(stack)
        port = str(unused_port())
        env = dict(os.environ, FG_CONTROL_PORT=port, FG_CHAT_KEY="chat", FG_BATCH_KEY="batch",
                   FG_UPSTREAM_KEY="mock-upstream", FG_BACKUP_KEY="mock-upstream",
                   FG_UPSTREAM=f"http://127.0.0.1:{first}{ROUTE}",
                   FG_BACKUP=f"http://127.0.0.1:{second}{ROUTE}", NO_PROXY="127.0.0.1")
        controller = run_process(stack, [CONTROLLER, port, "1", "1"], stdout=record)
        run_process(stack, [GATEWAY], env=env)
        wait_for(lambda: get_replica() == second)
        assert "node=local active=" in logs.read_text()
        controller.terminate()
        controller.wait(3)
        assert get_replica() == second, "lost cached snapshot"
        run_process(stack, [CONTROLLER, port, "2", "0"])
        wait_for(lambda: get_replica() == first)
        print("state sync, cached snapshot and controller restart passed")


if __name__ == "__main__":
    main()
