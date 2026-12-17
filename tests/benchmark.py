"""Compare identical open-loop bursts over real loopback HTTP, without paid APIs."""
import csv
import math
import os
import subprocess
import sys
import threading
from contextlib import ExitStack
from pathlib import Path

from control_test import run_process, wait_for
from integration import request
from mock_server import ModelServer


def ready():
    with request({}, "unknown") as response:
        return response.status == 401


def run(build, mode):
    with ExitStack() as stack:
        if mode != "direct":
            env = dict(os.environ, FG_BENCH_FIFO=str(int(mode == "fifo")),
                       FG_MAX_INFLIGHT="4", FG_WORKERS="4", FG_CHAT_WEIGHT="3",
                       FG_BATCH_CONCURRENCY="3" if mode == "reserved" else "4",
                       FG_CHAT_KEY="chat", FG_BATCH_KEY="batch", FG_UPSTREAM_KEY="mock-upstream",
                       FG_UPSTREAM="http://127.0.0.1:9001/v1/chat/completions", NO_PROXY="127.0.0.1")
            run_process(stack, [build / "flowgate"], env=env, stdout=subprocess.DEVNULL)
            wait_for(ready)
        target = "direct" if mode == "direct" else "gateway"
        output = subprocess.check_output([build / "flowbench", target], text=True)
        return list(csv.reader(output.splitlines()))


def main():
    build, destination = map(Path, sys.argv[1:])
    modes = ["direct", "fifo", "weighted", "reserved"]
    cycles = 12
    rows = []
    with ModelServer(9001) as model:
        threading.Thread(target=model.serve_forever, daemon=True).start()
        try:
            # Rotate order so each mode occupies each position equally often.
            for cycle in range(cycles):
                offset = cycle % len(modes)
                for mode in modes[offset:] + modes[:offset]:
                    rows.extend([mode, cycle, *row] for row in run(build, mode))
        finally:
            model.shutdown()
    with destination.open("w", newline="") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(["mode", "cycle", "lane", "first_us", "total_us", "launch_lag_us", "status", "ok"])
        writer.writerows(rows)
    for mode in modes:
        all_rows = [row for row in rows if row[0] == mode]
        good = [row for row in all_rows if row[-1] == "1"]
        print(mode, "success", len(good), "/", len(all_rows))
        for lane in ("chat", "batch"):
            times = sorted(int(r[3]) for r in good if r[2] == lane)
            if times:
                print(lane, "first event ms P50/P95/P99", *(
                    times[math.ceil(p * len(times)) - 1] / 1000 for p in (.5, .95, .99)))
    if len(rows) != cycles * len(modes) * 16 or any(row[-1] != "1" for row in rows):
        raise SystemExit("Incomplete workload, inspect CSV")


if __name__ == "__main__":
    main()
