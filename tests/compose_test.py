"""Run the packaged gateway with disposable credentials and a loopback model."""
import http.client
import json
import os
import shutil
import subprocess
import tempfile
import uuid
from pathlib import Path

from control_test import unused_port, wait_for

ROOT = Path(__file__).resolve().parents[1]


def main():
    with tempfile.TemporaryDirectory() as directory:
        folder = Path(directory)
        shutil.copy(ROOT / "compose.yaml", folder)
        (folder / "secrets").mkdir()
        for name, value in [("chat", "chat"), ("batch", "batch"), ("upstream", "mock-upstream")]:
            (folder / "secrets" / name).write_text(value)
        project = "fg-" + uuid.uuid4().hex
        port = unused_port()
        env = dict(os.environ, FG_UPSTREAM="http://127.0.0.1:9001/v1/chat/completions",
                   FG_HOST_PORT=str(port))

        def compose(*args):
            return subprocess.check_output(["docker", "compose", "-p", project, *args],
                                           env=env, cwd=folder, text=True, timeout=60).strip()

        def probe():
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            try:
                conn.request("GET", "/readyz")
                return conn.getresponse().status == 200
            except OSError:
                return False
            finally:
                conn.close()

        model = None
        try:
            compose("up", "-d", "--no-build")
            wait_for(probe)
            gateway = compose("ps", "-q", "gateway")
            model = subprocess.check_output(
                ["docker", "run", "--rm", "-d", "--network", "container:" + gateway,
                 "--mount", f"type=bind,source={ROOT},target=/src,readonly",
                 os.environ.get("FG_BUILD_IMAGE", "flowgate-integration:local"), "python3", "tests/mock_server.py"], text=True).strip()
            subprocess.run(["docker", "exec", gateway, "/usr/local/bin/curl", "-fsS",
                            "http://127.0.0.1:8080/readyz"], check=True)
            def model_ready():
                return subprocess.run(["docker", "exec", model, "python3", "-c",
                    "import socket; socket.create_connection(('127.0.0.1',9001),1).close()"],
                    stderr=subprocess.DEVNULL).returncode == 0
            wait_for(model_ready)
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
            try:
                conn.request("POST", "/v1/chat/completions", "{}", {"Authorization": "Bearer chat"})
                with conn.getresponse() as response:
                    assert response.status == 200
                    assert json.load(response)["trace"] == response.getheader("X-Request-ID")
            finally:
                conn.close()
            print("Compose secrets, readiness, host request and trace passed")
        except Exception:
            print(compose("logs", "--tail", "20"))
            raise
        finally:
            if model:
                subprocess.run(["docker", "stop", "--time", "1", model], check=False)
            compose("down", "--timeout", "5")


if __name__ == "__main__":
    main()
