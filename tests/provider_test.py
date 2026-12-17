"""Provider fallback only before dispatch, with real shared Redis admission."""
import json
import os
import subprocess
import sys
import tempfile
import threading
from contextlib import ExitStack
from pathlib import Path

from control_test import run_process, unused_port, wait_for
from integration import request, ROUTE
from mock_server import ModelServer


def model(stack, bearer):
    server = ModelServer(bearer=bearer)
    stack.callback(server.server_close)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    stack.callback(server.shutdown)
    return server


def main():
    with ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        port = str(unused_port())
        redis = run_process(stack, ["redis-server", "--port", port, "--bind", "127.0.0.1",
                                    "--dir", str(root), "--save", "", "--appendonly", "no"])
        first, second = model(stack, "one"), model(stack, "two")
        url = lambda peer: f"http://127.0.0.1:{peer.server_port}{ROUTE}"
        catalog = root / "models"
        catalog.write_text("provider FIRST 2 10000 1\nprovider SECOND 2 10000 2\n"
                           "model private 3 10000 2\nmodel shared 5 10000 4\n"
                           f"endpoint FIRST 2 {url(first)} private shared\n"
                           f"endpoint FIRST 1 {url(first)} shared\n"
                           f"endpoint SECOND 1 {url(second)} shared\n")
        env = dict(os.environ, FG_MODELS_FILE=str(catalog), FG_REDIS_PORT=port,
                   FG_PROVIDER_FIRST_KEY="one", FG_PROVIDER_SECOND_KEY="two",
                   FG_CHAT_KEY="chat", FG_BATCH_KEY="batch", NO_PROXY="127.0.0.1")
        for bad in ("0", "4", "two"):
            assert subprocess.run([sys.argv[1]], env=dict(env, FG_PROVIDER_ATTEMPTS=bad),
                                  timeout=3).returncode == 2

        def call(node, name="shared", **kwargs):
            return request(dict(max_tokens=12, model=name, include_usage=True, **kwargs), port=node)

        def ready(node):
            with call(node, "unknown") as result:
                return result.status == 400

        for node in [8080, 8081, 8082]:
            opts = {} if node == 8080 else {"FG_PROVIDER_ATTEMPTS": "2"}
            run_process(stack, [sys.argv[1]], env=dict(env, FG_PORT=str(node), **opts))
            wait_for(lambda: ready(node))

        # A slow stream occupies FIRST across gateways. The default policy must still
        # reject. The opt-in gateway can use SECOND but cannot replay its HTTP 429.
        with request(dict(max_tokens=12, model="private", stream=True), port=8082) as stream:
            assert stream.read(13) == b"data: hello\n\n"
            with call(8080) as result:
                assert result.status == 429 and b"provider concurrency" in result.read()
            with call(8081, status=429) as result:
                assert result.status == 429 and json.load(result)["replica"] == second.server_port
            first.release.set()
            stream.read()
        wait_for(lambda: subprocess.check_output(
            ["redis-cli", "-p", port, "--raw", "ZCARD", "flowgate:active:{flowgate:v1:provider:FIRST}"],
            text=True).strip() == "0")

        # The last FIRST request exhausts its RPM instead of its concurrency cap.
        with call(8080, "private") as result:
            assert json.load(result)["replica"] == first.server_port
        with call(8080) as result:
            assert result.status == 429 and b"provider quota" in result.read()
        with call(8081, "private") as result:
            assert result.status == 429
        with call(8081) as result:
            assert result.status == 200 and json.load(result)["replica"] == second.server_port
        with call(8081) as result:
            assert result.status == 429 and b"provider quota" in result.read()

        def counter(scope, field="requests"):
            return subprocess.check_output(["redis-cli", "-p", port, "--raw", "HGET",
                                            "flowgate:v1:" + scope, field], text=True).strip()

        wait_for(lambda: counter("model:shared", "tokens") == "14")
        for scope, count in [("chat", "4"), ("model:private", "2"), ("model:shared", "2"),
                             ("provider:FIRST", "2"), ("provider:SECOND", "2")]:
            assert counter(scope) == count, scope
        redis.terminate()
        redis.wait(3)
        with call(8081) as result:
            assert result.status == 503
        assert (first.calls, second.calls) == (2, 2)
        print("shared provider selection, default policy, model restriction and exact charges passed")


if __name__ == "__main__":
    main()
