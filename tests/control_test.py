"""Real TCP integration between the controller, gateway and two model replicas."""
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from contextlib import ExitStack
from pathlib import Path
import tempfile

from integration import ROUTE, request
from mock_server import ModelServer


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


def get_replica(port=8080):
    with request({}, port=port) as response:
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
    gateway, controller_bin = sys.argv[1:3]
    use_zk = "--discover" in sys.argv
    with ExitStack() as stack:
        logs = Path(stack.enter_context(tempfile.TemporaryDirectory())) / "controller.log"
        record = stack.enter_context(logs.open("w"))
        first, second = start_model(stack), start_model(stack)
        port = str(unused_port())
        env = dict(os.environ, FG_CONTROL_PORT=port, FG_CHAT_KEY="chat", FG_BATCH_KEY="batch",
                   FG_UPSTREAM_KEY="mock-upstream", FG_BACKUP_KEY="mock-upstream",
                   FG_UPSTREAM=f"http://127.0.0.1:{first}{ROUTE}",
                   FG_BACKUP=f"http://127.0.0.1:{second}{ROUTE}", NO_PROXY="127.0.0.1")
        if use_zk:
            env.pop("FG_CONTROL_PORT")
            env["FG_ZOOKEEPER"] = "127.0.0.1:2181"
        route_file = logs.with_name("routes")
        route_file.write_text("1 1")
        controller = run_process(stack, [controller_bin, port, "--routes", str(route_file)],
                                 stdout=record, stderr=record, env=env)
        cache = logs.with_name("routes.cache")
        one = run_process(stack, [gateway], env=dict(env, FG_ROUTE_CACHE=str(cache)))
        run_process(stack, [gateway], env=dict(env, FG_NODE="other", FG_PORT="8081"))
        wait_for(lambda: get_replica() == second and get_replica(8081) == second, 12)
        assert "node=local active=" in logs.read_text()
        assert "node=other active=" in logs.read_text()
        route_file.write_text("2 0 1")
        controller.send_signal(signal.SIGHUP)
        wait_for(lambda: all(any(f"node={node} " in line and "applied_revision=2" in line
                                 for line in logs.read_text().splitlines())
                             for node in ("local", "other")))
        assert {get_replica(), get_replica()} == {first, second}
        route_file.write_text("3 1")
        controller.send_signal(signal.SIGHUP)
        wait_for(lambda: "applied_revision=3" in logs.read_text())
        route_file.write_text("4 0 64")
        controller.send_signal(signal.SIGHUP)
        wait_for(lambda: "keeping revision 3" in logs.read_text())
        wait_for(lambda: get_replica() == second and get_replica(8081) == second)
        controller.terminate()
        controller.wait(3)
        assert get_replica() == second, "lost cached snapshot"
        wait_for(lambda: cache.exists() and cache.read_bytes().split(b"\n", 1)[1].startswith(b"\x08\x03"))
        one.terminate()
        one.wait(3)
        run_process(stack, [gateway], env=dict(env, FG_ROUTE_CACHE=str(cache)))
        wait_for(lambda: get_replica() == second)
        new_port = str(unused_port()) if use_zk else port
        run_process(stack, [controller_bin, new_port, "4", "0"], env=env)
        wait_for(lambda: get_replica() == first and get_replica(8081) == first, 15)
        print("state sync, cached snapshot and controller restart passed")


if __name__ == "__main__":
    main()
