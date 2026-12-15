"""Check admission, queue expiry and cancellation while all batch workers are busy."""
import http.client
import os
import sys
import threading
from contextlib import ExitStack

from control_test import run_process, wait_for
from integration import ROUTE, request
from mock_server import ModelServer


def metrics(key="observer"):
    conn = http.client.HTTPConnection("127.0.0.1", 8080, timeout=2)
    try:
        conn.request("GET", "/metrics", headers={"Authorization": "Bearer " + key})
        with conn.getresponse() as response:
            if key != "observer":
                assert response.status == 401
                return {}
            assert response.status == 200
            lines = response.read().decode().splitlines()
            values = {name.removeprefix("flowgate_"): int(count)
                      for name, count in (line.split() for line in lines if line.startswith("flowgate_"))}
            assert values["accepted_total"] == sum(values[name] for name in (
                "active", "waiting", "finished_total", "queue_cancelled_total", "queue_expired_total"))
            return values
    finally:
        conn.close()


def submit_batch():
    conn = http.client.HTTPConnection("127.0.0.1", 8080, timeout=2)
    conn.request("POST", ROUTE, "{}", {"Authorization": "Bearer batch"})
    return conn


def main():
    with ExitStack() as stack:
        model = stack.enter_context(ModelServer())
        threading.Thread(target=model.serve_forever, daemon=True).start()
        stack.callback(model.shutdown)
        env = dict(os.environ, FG_CHAT_KEY="chat", FG_BATCH_KEY="batch", FG_METRICS_KEY="observer",
                   FG_QUEUE_CAPACITY="1", FG_QUEUE_TIMEOUT_MS="600",
                   FG_UPSTREAM_KEY="mock-upstream", NO_PROXY="127.0.0.1",
                   FG_UPSTREAM=f"http://127.0.0.1:{model.server_port}{ROUTE}")
        run_process(stack, [sys.argv[1]], env=env)
        wait_for(lambda: metrics()["waiting"] == 0)
        metrics("batch")
        stack.callback(model.release.set)
        for _ in range(3):
            stream = stack.enter_context(request({"stream": True}, "batch"))
            assert stream.read(13) == b"data: hello\n\n"

        pending = submit_batch()
        wait_for(lambda: metrics()["waiting"] == 1)
        with request({}, "batch") as excess:
            assert excess.status == 429
        pending.close()
        wait_for(lambda: metrics()["queue_cancelled_total"] == 1)

        with request({}, "batch") as expired:
            assert expired.status == 504
            assert b"queue timeout" in expired.read()
        stats = metrics()
        assert stats["active"] == 3 and stats["waiting"] == 0
        assert stats["queue_expired_total"] == 1 and stats["rejected_total"] == 1

        # The earlier streams have outlived their queue timer. They must remain intact.
        model.release.set()
        wait_for(lambda: metrics()["active"] == 0)
        assert metrics()["finished_total"] == 3
        assert model.calls == 3, "queued cancellation, expiry or overflow reached the model"
        with request({}, "batch") as new_request:
            assert new_request.status == 200
        print("queue withdrawal, timeouts, admission limits and counters passed")


if __name__ == "__main__":
    main()
