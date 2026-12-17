"""Profile only the gateway under concurrent large SSE bursts."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import os
import signal
import subprocess
import sys

from control_test import run_process, wait_for
from integration import request
from mock_server import ModelServer
import threading


def main():
    gateway, profile = sys.argv[1:3]
    use_perf = sys.argv[3:] == ["--perf"]
    with ExitStack() as stack:
        model = stack.enter_context(ModelServer(9001))
        model.release.set()
        threading.Thread(target=model.serve_forever, daemon=True).start()
        stack.callback(model.shutdown)
        env = dict(os.environ, FG_CHAT_KEY="chat", FG_BATCH_KEY="batch",
                   FG_UPSTREAM_KEY="mock-upstream", NO_PROXY="127.0.0.1", FG_MAX_INFLIGHT="16")
        if not use_perf:
            env.update(CPUPROFILE=profile, CPUPROFILE_FREQUENCY="500", LD_PRELOAD="libprofiler.so.0")
        proc = run_process(stack, [gateway], env=env, stdout=subprocess.DEVNULL)

        def ready():
            with request({}, "bad") as response:
                return response.status == 401

        def send(i):
            with request({"stream": True, "burst": True, "id": i}) as response:
                return response.status == 200 and response.read().endswith(b"data: [DONE]\n\n")

        wait_for(ready)
        if use_perf:
            # Restrict sampling to this fixture's gateway and its threads.
            recorder = run_process(stack, ["perf", "record", "-e", "cpu-clock:u", "-F", "499",
                                           "--call-graph", "fp", "-o", profile, "-p", str(proc.pid)])
        with ThreadPoolExecutor(12) as pool:
            if not all(pool.map(send, range(192))):
                raise RuntimeError("profile load failed")
        if use_perf:
            if recorder.poll() is not None:
                raise RuntimeError("perf stopped before the workload completed")
            recorder.send_signal(signal.SIGINT)
            if recorder.wait(10) not in (0, -signal.SIGINT):
                raise RuntimeError("perf recording failed")
        proc.terminate()
        if proc.wait(5):
            raise RuntimeError("gateway did not drain")


if __name__ == "__main__":
    main()
