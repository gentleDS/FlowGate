"""Two local gateway processes share one isolated Redis instance."""
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from tempfile import TemporaryDirectory

from control_test import run_process, start_model, unused_port, wait_for
from integration import ROUTE, request


def status(data, key="chat", port=8080):
    with request(data, key, port=port) as response:
        response.read()
        return response.status


def main():
    with ExitStack() as stack:
        temp = stack.enter_context(TemporaryDirectory())
        model = start_model(stack)
        redis_port = str(unused_port())
        redis = run_process(stack, ["redis-server", "--port", redis_port, "--bind", "127.0.0.1",
                                    "--dir", temp, "--save", "", "--appendonly", "no"])

        def redis_cli(*args):
            return subprocess.check_output(["redis-cli", "-p", redis_port, "--raw", *args],
                                           text=True).strip()

        for port in (8080, 8081):
            env = dict(os.environ, FG_PORT=str(port), FG_CHAT_KEY="chat", FG_BATCH_KEY="batch",
                       FG_UPSTREAM_KEY="mock-upstream", FG_REDIS_PORT=redis_port,
                       FG_RPM="5", FG_TPM="1500", NO_PROXY="127.0.0.1",
                       FG_UPSTREAM=f"http://127.0.0.1:{model}{ROUTE}")
            run_process(stack, [sys.argv[1]], env=env)
            wait_for(lambda: status({}, port=port) == 400)

        data = {"max_tokens": 30, "include_usage": True}
        assert status({"max_tokens": 1500}) == 429
        assert status(data) == 200
        wait_for(lambda: redis_cli("HGET", "flowgate:v1:chat", "tokens") == "7")
        # A single-line usage record spans two HTTP chunks.
        with ThreadPoolExecutor(12) as pool:
            with request(dict(data, stream=True), port=8081) as response:
                assert response.status == 200
                assert response.read(13) == b"data: hello\n\n"
                response.read()
            wait_for(lambda: redis_cli("HGET", "flowgate:v1:chat", "tokens") == "19")
            results = list(pool.map(lambda i: status(data, port=8080+i%2), range(12)))
        assert results.count(200) == 3 and results.count(429) == 9, results
        assert status({"max_tokens": 1, "max_completion_tokens": 1}, "batch") == 400
        assert status({"max_completion_tokens": 900}, "batch") == 200
        assert status({"max_tokens": 900}, "batch", 8081) == 429
        assert redis_cli("HGET", "flowgate:v1:batch", "requests") == "1"
        redis.terminate()
        redis.wait(3)
        assert status(data, "batch") == 503
        print("shared RPM, isolated TPM, JSON/SSE settlement and Redis outage passed")


if __name__ == "__main__":
    main()
