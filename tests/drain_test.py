"""Exercise signal-driven drainage while another socket probes readiness."""
import http.client
import json
import os
import sys
import threading
from contextlib import ExitStack
from tempfile import TemporaryFile

from control_test import run_process, wait_for
from integration import request, ROUTE
from mock_server import ModelServer


def check(path):
    conn = http.client.HTTPConnection("127.0.0.1", 8080, timeout=2)
    try:
        conn.request("GET", path)
        with conn.getresponse() as response:
            response.read()
            return response.status
    finally:
        conn.close()


def main():
    with ExitStack() as stack:
        model = stack.enter_context(ModelServer())
        threading.Thread(target=model.serve_forever, daemon=True).start()
        stack.callback(model.shutdown)
        log = stack.enter_context(TemporaryFile(mode="w+"))
        env = dict(os.environ, FG_CHAT_KEY="chat", FG_BATCH_KEY="batch",
                   FG_UPSTREAM_KEY="mock-upstream", NO_PROXY="127.0.0.1",
                   FG_UPSTREAM=f"http://127.0.0.1:{model.server_port}{ROUTE}",
                   FG_DRAIN_SECONDS="4", FG_ACCESS_LOG="1")
        proc = run_process(stack, [sys.argv[1]], env=env, stderr=log)
        wait_for(lambda: check("/readyz") == 200)
        with request({"prompt": "private-text"}) as response:
            trace = response.getheader("X-Request-ID")
            assert trace and trace == json.load(response)["trace"]
        with request({"stream": True}) as response:
            assert response.read(13) == b"data: hello\n\n"
            proc.terminate()
            wait_for(lambda: check("/readyz") == 503, 2)
            assert check("/healthz") == 200
            with request({}) as rejected:
                assert rejected.status == 503
            model.release.set()
            assert response.read() == b"data: [DONE]\n\n"
        assert proc.wait(5) == 0
        log.seek(0)
        text = log.read()
        assert "private-text" not in text and "mock-upstream" not in text
        events = [json.loads(line) for line in text.splitlines() if line.startswith("{")]
        assert len(events) == 3 and len({e["request_id"] for e in events}) == 3
        assert any(e["request_id"] == trace and e["status"] == 200 for e in events)


if __name__ == "__main__":
    main()
