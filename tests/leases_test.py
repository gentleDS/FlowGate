"""Exercise the distributed concurrency boundary with real Redis and two gateways."""
import os
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

from control_test import run_process, unused_port, wait_for
from integration import request, ROUTE
from mock_server import ModelServer
from quota_test import status

ACTIVE = "flowgate:active:{flowgate:v1:SHARED}"
WINDOW = "flowgate:v1:SHARED"
STREAM = {"max_tokens": 20, "stream": True}
NORMAL = {"max_tokens": 20, "include_usage": True}


def main():
    with ExitStack() as stack:
        temp = Path(stack.enter_context(TemporaryDirectory()))
        model = stack.enter_context(ModelServer())
        threading.Thread(target=model.serve_forever, daemon=True).start()
        stack.callback(model.shutdown)
        stack.callback(model.release.set)
        password = "local-only-test"
        host, port = "127.0.0.2", str(unused_port())
        run_process(stack, ["redis-server", "--port", port, "--bind", host,
                            "--dir", str(temp), "--save", "", "--appendonly", "no",
                            "--requirepass", password])

        def redis(*args):
            return subprocess.check_output(["redis-cli", "-h", host, "-p", port, "--raw", *args],
                                           env=dict(os.environ, REDISCLI_AUTH=password),
                                           text=True).strip()

        apps = temp / "apps.conf"
        apps.write_text("SHARED chat 3 6 100 20000 1\nOTHER chat 2 3 100 20000 2\n")
        secret = temp / "password"
        secret.write_text(password + "\n")
        env = dict(os.environ, FG_APPS_FILE=str(apps), FG_APP_SHARED_KEY="shared",
                   FG_APP_OTHER_KEY="other", FG_REDIS_HOST=host, FG_REDIS_PORT=port,
                   FG_REDIS_PASSWORD_FILE=str(secret), FG_REQUEST_TIMEOUT_MS="2200",
                   FG_UPSTREAM_KEY="mock-upstream", NO_PROXY="127.0.0.1",
                   FG_UPSTREAM=f"http://127.0.0.1:{model.server_port}{ROUTE}")
        processes = {}
        for gateway in (8080, 8081):
            processes[gateway] = run_process(stack, [sys.argv[1]], env=dict(env, FG_PORT=str(gateway)))
            wait_for(lambda: status({}, "shared", gateway) == 400)
        wait_for(lambda: redis("PING") == "PONG")

        def enter(gateway):
            return request(STREAM, "shared", port=gateway)

        # One slot, simultaneous contenders. Only the winner may spend RPM/TPM.
        with ThreadPoolExecutor(2) as pool:
            responses = list(pool.map(enter, processes))
        for response in responses:
            stack.callback(response.close)
        assert sorted(r.status for r in responses) == [200, 429]
        winner, rejected = sorted(responses, key=lambda r: r.status)
        assert winner.read(13) == b"data: hello\n\n"
        assert b"concurrency exceeded" in rejected.read()
        assert redis("HGET", WINDOW, "requests") == "1" and model.calls == 1
        assert status(NORMAL, "other") == 200
        # Advance just the budget window. Outstanding calls must still consume a slot.
        redis("PEXPIRE", WINDOW, "1")
        wait_for(lambda: redis("EXISTS", WINDOW) == "0")
        assert status(NORMAL, "shared") == 429
        assert redis("EXISTS", WINDOW) == "0"
        winner.close()
        wait_for(lambda: redis("ZCARD", ACTIVE) == "0")
        assert status(NORMAL, "shared", 8081) == 200
        wait_for(lambda: redis("HGET", WINDOW, "tokens") == "7")

        # SIGKILL bypasses all destructors. No other process has the owner's ticket.
        with enter(8080) as abandoned:
            assert abandoned.read(13) == b"data: hello\n\n"
            processes[8080].kill()
            processes[8080].wait(3)
            assert 0 < int(redis("PTTL", ACTIVE)) <= 6200
            assert status(NORMAL, "shared", 8081) == 429
            wait_for(lambda: redis("EXISTS", ACTIVE) == "0", 8)
        assert status(NORMAL, "shared", 8081) == 200
        print("distributed admission, cross-window cancellation and crash recovery passed")


if __name__ == "__main__":
    main()
