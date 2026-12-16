"""A single admission worker must serve multiple simultaneous upstream sockets."""
import http.client
import os
import sys
import threading
from contextlib import ExitStack

from control_test import run_process, wait_for
from integration import ROUTE, request
from mock_server import ModelServer


def main():
    with ExitStack() as stack:
        model = stack.enter_context(ModelServer())
        threading.Thread(target=model.serve_forever, daemon=True).start()
        stack.callback(model.shutdown)
        stack.callback(model.release.set)
        env = dict(os.environ, FG_CHAT_KEY="chat", FG_BATCH_KEY="batch", FG_WORKERS="1",
                   FG_MAX_INFLIGHT="9", FG_BATCH_CONCURRENCY="8", FG_QUEUE_TIMEOUT_MS="250",
                   FG_UPSTREAM_KEY="mock-upstream", NO_PROXY="127.0.0.1",
                   FG_UPSTREAM=f"http://127.0.0.1:{model.server_port}{ROUTE}")

        def start(port, **options):
            run_process(stack, [sys.argv[1]], env=dict(env, FG_PORT=str(port), **options))
            def ready():
                with request({}, "bad", port=port) as response:
                    return response.status == 401
            wait_for(ready)

        start(8080)
        streams = []
        for _ in range(8):
            stream = stack.enter_context(request({"stream": True}, "batch"))
            assert stream.read(13) == b"data: hello\n\n"
            streams.append(stream)
        with request({}, "batch") as queued:
            assert queued.status == 504 and b"queue timeout" in queued.read()
        with request({}) as online:
            assert online.status == 200
        streams[0].close()
        with request({}, "batch") as replacement:
            assert replacement.status == 200

        start(8081, FG_IDLE_TIMEOUT_MS="180")
        with request({"stream": True}, port=8081) as idle:
            assert idle.read(13) == b"data: hello\n\n"
            try:
                idle.read()
            except http.client.IncompleteRead:
                pass
            else:
                raise AssertionError("idle stream was falsely completed")
        start(8082, FG_FIRST_BYTE_TIMEOUT_MS="120")
        with request({"hold_headers": True}, port=8082) as slow:
            assert slow.status == 504
        model.release.set()
        for stream in streams[1:]:
            assert stream.read() == b"data: [DONE]\n\n"
        start(8083, FG_HEALTH_PATH="/health")
        model.healthy.clear()
        def healthy(status):
            with request({}, port=8083) as response:
                return response.status == status
        wait_for(lambda: healthy(503))
        model.healthy.set()
        wait_for(lambda: healthy(200))
        print("one worker, eight concurrent streams, isolation, cancellation and deadlines passed")


if __name__ == "__main__":
    main()
