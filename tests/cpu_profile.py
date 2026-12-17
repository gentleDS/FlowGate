"""Profile only the gateway under a concurrent large SSE bursts."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import os
import subprocess
import sys

from control_test import run_process, wait_for
from integration import request
from mock_server import ModelServer
import threading


def main():
    gateway, profile = sys.argv[1:]
    with ExitStack() as stack:
        model = stack.enter_context(ModelServer(9001))
        model.release.set()
        threading.Thread(target=model.serve_forever, daemon=True).start()
        stack.callback(model.shutdown)
        env = dict(os.environ, FG_CHAT_KEY="chat", FG_BATCH_KEY="batch",
                   FG_UPSTREAM_KEY="mock-upstream", NO_PROXY="127.0.0.1", FG_MAX_INFLIGHT="16",
                   CPUPROFILE=profile, CPUPROFILE_FREQUENCY="500", LD_PRELOAD="libprofiler.so.0")
        proc = run_process(stack, [gateway], env=env, stdout=subprocess.DEVNULL)

        def ready():
            with request({}, "bad") as response:
                return response.status == 401

        def send(i):
            with request({"stream": True, "burst": True, "id": i}) as response:
                return response.status == 200 and response.read().endswith(b"data: [DONE]\n\n")

        wait_for(ready)
        with ThreadPoolExecutor(12) as pool:
            if not all(pool.map(send, range(192))):
                raise RuntimeError("profile load failed")
        proc.terminate()
        if proc.wait(5):
            raise RuntimeError("gateway did not drain")


if __name__ == "__main__":
    main()
