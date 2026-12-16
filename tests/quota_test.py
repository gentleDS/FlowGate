"""Two local gateway processes share one isolated Redis instance."""
import os
import json
import subprocess
import sys
from pathlib import Path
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
        apps = Path(temp) / "apps.conf"
        apps.write_text("SEARCH chat 1 2 2 2500\nHELP chat 2 4 1 1500\nJOBS batch 1 1 3 5000\n")
        custom = dict(os.environ, FG_APPS_FILE=str(apps), FG_APP_SEARCH_KEY="search",
                      FG_APP_HELP_KEY="help", FG_APP_JOBS_KEY="jobs",
                      FG_UPSTREAM_KEY="mock-upstream", FG_REDIS_PORT=redis_port,
                      FG_UPSTREAM=f"http://127.0.0.1:{model}{ROUTE}", NO_PROXY="127.0.0.1")
        invalid = dict(custom, FG_APP_SEARCH_KEY="help", FG_PORT="8084")
        assert subprocess.run([sys.argv[1]], env=invalid, timeout=3).returncode == 2
        for port in (8082, 8083):
            run_process(stack, [sys.argv[1]], env=dict(custom, FG_PORT=str(port)))
            wait_for(lambda: status({}, "chat", port) == 401)
        assert status({"max_tokens": 900, "n": 3}, "search", 8082) == 429
        assert status(data, "search", 8082) == 200
        assert status(data, "search", 8083) == 200
        assert status(data, "search", 8082) == 429
        assert status(data, "help", 8083) == 200
        assert status(data, "help", 8082) == 429
        assert status(data, "jobs", 8082) == 200
        assert redis_cli("HGET", "flowgate:v1:SEARCH", "requests") == "2"
        assert redis_cli("HGET", "flowgate:v1:HELP", "requests") == "1"
        # Different apps and models compete for the same provider budget.
        catalog = Path(temp) / "models.conf"
        second = start_model(stack)
        catalog.write_text("provider P 2 10000 3\nmodel fast 1 4000 2\nmodel deep 3 6000 2\n"
                           f"endpoint P 1 http://127.0.0.1:{model}{ROUTE} fast\n"
                           f"endpoint P 2 http://127.0.0.1:{second}{ROUTE} deep\n")
        apps.write_text("A chat 2 4 10 20000 3\nB batch 1 4 10 20000 3\n")
        catalog_env = dict(os.environ, FG_APPS_FILE=str(apps), FG_APP_A_KEY="a", FG_APP_B_KEY="b",
                           FG_REDIS_PORT=redis_port, FG_MODELS_FILE=str(catalog),
                           FG_PROVIDER_P_KEY="mock-upstream", NO_PROXY="127.0.0.1")
        for port in (8084, 8085):
            run_process(stack, [sys.argv[1]], env=dict(catalog_env, FG_PORT=str(port)))
            wait_for(lambda: status(dict(data, model="unknown"), "a", port) == 400)
        with request(dict(data, model="fast"), "a", port=8084) as response:
            assert json.load(response)["replica"] == model
        with request(dict(data, model="fast"), "b", port=8085) as response:
            assert response.status == 429 and b"model quota" in response.read()
        assert redis_cli("EXISTS", "flowgate:v1:B") == "0"
        with request(dict(data, model="deep"), "b", port=8085) as response:
            assert json.load(response)["replica"] == second
        with request(dict(data, model="deep"), "a", port=8084) as response:
            assert response.status == 429 and b"provider quota" in response.read()
        wait_for(lambda: redis_cli("HGET", "flowgate:v1:provider:P", "tokens") == "14")
        for scope in ("A", "B", "model:fast", "model:deep"):
            assert redis_cli("HGET", "flowgate:v1:" + scope, "requests") == "1"
            assert redis_cli("HGET", "flowgate:v1:" + scope, "tokens") == "7"
        redis.terminate()
        redis.wait(3)
        assert status(data, "batch") == 503
        print("shared RPM, isolated TPM, JSON/SSE settlement and Redis outage passed")


if __name__ == "__main__":
    main()
