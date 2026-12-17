"""Compare two builds after the same loopback client stops and resumes reading."""
import csv
import math
import os
import subprocess
import sys
import threading
import time
from contextlib import ExitStack

from control_test import run_process, wait_for
from integration import ROUTE
from lifecycle_test import metrics, slow_stream
from mock_server import BURST_COUNT, BURST_EVENT, ModelServer

TRAILER = b"data: [DONE]\n\n"


def measure():
    wait_for(lambda: metrics()["active"] == 0)
    before = metrics()
    with slow_stream() as response:
        assert response.status == 200
        wait_for(lambda: metrics()["downstream_blocked"] == 1)
        started = time.perf_counter_ns()
        for _ in range(BURST_COUNT):
            assert response.read(len(BURST_EVENT)) == BURST_EVENT
        assert response.read() == TRAILER
        elapsed = (time.perf_counter_ns() - started) / 1e6
    wait_for(lambda: metrics()["active"] == 0)
    after = metrics()
    resumed = after["downstream_resumes_total"] - before["downstream_resumes_total"]
    assert resumed > 0 and after["downstream_timeouts_total"] == 0
    return round(elapsed, 3), resumed


def run(binary, env):
    with ExitStack() as stack:
        run_process(stack, [binary], env=env, stdout=subprocess.DEVNULL)
        wait_for(lambda: bool(metrics()))
        measure()  # Warm the pool and exclude this transfer.
        return [measure() for _ in range(5)]


def main():
    old, new, path = sys.argv[1:]
    samples = {"before": [], "after": []}
    with ExitStack() as stack:
        model = stack.enter_context(ModelServer())
        threading.Thread(target=model.serve_forever, daemon=True).start()
        stack.callback(model.shutdown)
        env = dict(os.environ, FG_CHAT_KEY="chat", FG_BATCH_KEY="batch", FG_METRICS_KEY="observer",
                   FG_UPSTREAM_KEY="mock-upstream", NO_PROXY="127.0.0.1",
                   FG_UPSTREAM=f"http://127.0.0.1:{model.server_port}{ROUTE}")
        with open(path, "w", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(["round", "build", "read_ms", "resumes"])
            for index in range(8):
                order = [("before", old), ("after", new)]
                if index % 2:
                    order.reverse()
                for label, binary in order:
                    for elapsed, resumes in run(binary, env):
                        writer.writerow([index + 1, label, elapsed, resumes])
                        samples[label].append(elapsed)
    for name, times in samples.items():
        times.sort()
        print(name, len(times), "P50", times[math.ceil(0.50*len(times))-1],
              "P95", times[math.ceil(0.95*len(times))-1])


if __name__ == "__main__":
    main()
