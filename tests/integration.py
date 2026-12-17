"""Exercise the real Muduo listener, dispatcher, curl and downstream socket."""
import http.client as http
import json
import os
import socket
import subprocess
import sys
import threading
import time
import unittest
from contextlib import closing

from mock_server import ModelServer

ROUTE = "/v1/chat/completions"


def request(data, key="chat", path=ROUTE, port=8080):
    conn = http.HTTPConnection("127.0.0.1", port, timeout=3)
    conn.request("POST", path, json.dumps(data), {"Authorization": f"Bearer {key}", "Connection": "close"})
    try:
        return conn.getresponse()
    finally:
        conn.close()


class GatewayTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.model = ModelServer()
        cls.addClassCleanup(cls.model.server_close)
        threading.Thread(target=cls.model.serve_forever, daemon=True).start()
        cls.addClassCleanup(cls.model.shutdown)
        env = dict(os.environ, FG_CHAT_KEY="chat", FG_BATCH_KEY="batch",
                   FG_UPSTREAM_KEY="mock-upstream", NO_PROXY="127.0.0.1",
                   FG_UPSTREAM=f"http://127.0.0.1:{cls.model.server_port}{ROUTE}")
        cls.gateway = subprocess.Popen([GATEWAY], env=env)
        cls.addClassCleanup(cls.gateway.wait, timeout=5)
        cls.addClassCleanup(cls.gateway.terminate)
        for _ in range(100):
            if cls.gateway.poll() is not None:
                raise RuntimeError("gateway exited during startup")
            try:
                with socket.create_connection(("127.0.0.1", 8080), timeout=1):
                    return
            except ConnectionRefusedError:
                time.sleep(0.02)
        raise TimeoutError("gateway is not listening")

    def setUp(self):
        self.model.release.clear()
        self.addCleanup(self.model.release.set)

    def test_route_and_application_auth(self):
        for key, path, expected in [("unknown", ROUTE, 401), ("chat", "/admin", 404)]:
            with request({}, key, path) as response:
                self.assertEqual(response.status, expected)
                self.assertTrue(json.load(response)["error"])

    def test_keepalive_and_status(self):
        ports = set()
        for i in range(8):
            data = {"index": i, "status": 429 if i == 7 else 200}
            with request(data, "batch") as response:
                self.assertEqual(response.status, data["status"])
                obj = json.load(response)
                self.assertEqual(obj["echo"], data)
                ports.add(obj["port"])
        # At most one upstream socket per worker is needed for sequential requests.
        self.assertLessEqual(len(ports), 4)

    def test_empty_responses_preserve_next_message(self):
        with closing(http.HTTPConnection("127.0.0.1", 8080, timeout=3)) as conn:
            conn.connect()
            original = conn.sock
            headers = {"Authorization": "Bearer chat"}
            for code in (204, 304, 200):
                conn.request("POST", ROUTE, json.dumps({"empty": True, "status": code}), headers)
                with conn.getresponse() as response:
                    self.assertEqual(response.status, code)
                    self.assertEqual(bool(response.chunked), code == 200)
                    self.assertEqual(response.read(), b"")
                    self.assertIs(conn.sock, original)
            conn.request("POST", ROUTE, "{}", headers)
            with conn.getresponse() as response:
                self.assertEqual(json.load(response)["echo"], {})
                self.assertIs(conn.sock, original)

    def test_client_reuse_and_reauthentication(self):
        self.model.release.set()
        with closing(http.HTTPConnection("127.0.0.1", 8080, timeout=3)) as conn:
            conn.connect()
            original = conn.sock
            for key, stream in [("batch", True), ("chat", False), ("invalid", False)]:
                conn.request("POST", ROUTE, json.dumps({"stream": stream}),
                             {"Authorization": "Bearer " + key})
                self.assertIs(conn.sock, original)
                with conn.getresponse() as response:
                    if key == "invalid":
                        self.assertEqual(response.status, 401)
                        self.assertTrue(response.will_close)
                    else:
                        self.assertFalse(response.will_close)
                        self.assertEqual(response.status, 200)
                        if stream:
                            self.assertTrue(response.read().endswith(b"data: [DONE]\n\n"))
                        else:
                            self.assertEqual(json.load(response)["echo"], {"stream": False})

    def test_pipelined_requests_stay_ordered(self):
        with closing(socket.create_connection(("127.0.0.1", 8080), timeout=3)) as client:
            head = (b"POST /v1/chat/completions HTTP/1.1\r\nHost: local\r\n"
                    b"Authorization: Bearer chat\r\nContent-Length: 7\r\n")
            client.sendall(head + b'\r\n{"n":1}' + head + b'Connection: close\r\n\r\n{"n":2}')
            with client.makefile("rb") as stream:
                received = stream.read()
            self.assertEqual(received.count(b"HTTP/1.1 200"), 2)
            self.assertLess(received.index(b'"n": 1'), received.index(b'"n": 2'))

    def test_first_event_arrives_before_response_finishes(self):
        with request({"stream": True}) as response:
            self.assertEqual(response.getheader("Content-Type"), "text/event-stream")
            self.assertEqual(response.read(13), b"data: hello\n\n")
            self.model.release.set()
            self.assertEqual(response.read(), b"data: [DONE]\n\n")

    def test_upstream_truncation_is_not_success(self):
        with request({"stream": True, "truncate": True}) as response:
            with self.assertRaises(http.IncompleteRead):
                response.read()

    def test_batch_cap_and_cancel(self):
        streams = []
        for _ in range(3):
            response = request({"stream": True}, "batch")
            streams.append(response)
            self.addCleanup(response.close)
            self.assertEqual(response.read(13), b"data: hello\n\n")
        with request({"interactive": True}) as response:
            self.assertEqual(response.status, 200)
        # The mock still holds all three upstream streams; cancellation frees one slot.
        streams[0].close()
        with request({}, "batch") as response:
            self.assertEqual(response.status, 200)

    def test_retry_after(self):
        with request({"status": 429, "retry_after": 1}) as response:
            self.assertEqual(response.status, 429)
            self.assertEqual(response.getheader("Retry-After"), "1")
            response.read()
        with request({}) as response:
            self.assertEqual(response.status, 503)
        time.sleep(1.1)
        with request({}) as response:
            self.assertEqual(response.status, 200)

    def test_body_limit(self):
        with closing(socket.create_connection(("127.0.0.1", 8080), timeout=2)) as conn:
            conn.sendall(b"POST /v1/chat/completions HTTP/1.1\r\nHost: local\r\n"
                         b"Content-Length: 1048577\r\n\r\n")
            self.assertIn(b" 413 ", conn.recv(256))


if __name__ == "__main__":
    GATEWAY = sys.argv.pop(1)
    unittest.main(verbosity=2)
