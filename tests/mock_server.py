"""Loopback-only HTTP fixture. All payloads are synthetic, no model calls."""
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


BURST_EVENT = b"data: " + b"x" * 16376 + b"\n\n"
BURST_COUNT = 512


class ModelHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_GET(self):
        self.send_response(200 if self.path == "/health" and self.server.healthy.is_set()
                           and not self.headers.get("Authorization") else 503)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_POST(self):
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.headers.get("Authorization") != "Bearer " + self.server.bearer:
            self.send_error(403)
            return
        with self.server.calls_lock:
            self.server.calls += 1
        if data.get("empty"):
            status = data["status"]
            self.send_response(status)
            if status == 200:
                self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if data.get("hold_headers"):
            self.server.release.wait(timeout=3)
            self.close_connection = True
            return
        if data.get("stream"):
            if data.get("bench"):
                time.sleep(0.15 if data["bench"] == "batch" else 0.015)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            if data.get("burst"):
                try:
                    for _ in range(BURST_COUNT):
                        self.chunk(BURST_EVENT)
                    self.chunk(b"data: [DONE]\n\n")
                    self.chunk(b"")
                except (BrokenPipeError, ConnectionResetError):
                    self.close_connection = True
                return
            self.chunk(b"data: hel")
            self.chunk(b"lo\n\n")
            if data.get("truncate"):
                self.close_connection = True
                return
            # The test intentionally withholds the rest until the client sees event one.
            if not data.get("include_usage") and not data.get("bench"):
                self.server.release.wait(timeout=6)
            if data.get("include_usage"):
                self.chunk(b'data: {"usage":{"total_')
                self.chunk(b'tokens":12}}\n\n')
            self.chunk(b"data: [DONE]\n\n")
            self.chunk(b"")
            return
        result = {"trace": self.headers.get("X-Request-ID"), "echo": data, "port": self.client_address[1],
                  "replica": self.server.server_port}
        if data.get("include_usage"):
            result["usage"] = {"total_tokens": 7}
        payload = json.dumps(result).encode()
        self.send_response(data.get("status", 200))
        if data.get("retry_after"):
            self.send_header("Retry-After", str(data["retry_after"]))
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def chunk(self, value):
        self.wfile.write(b"%x\r\n" % len(value) + value + b"\r\n")
        self.wfile.flush()


class ModelServer(ThreadingHTTPServer):
    request_queue_size = 64
    def __init__(self, port=0, bearer="mock-upstream"):
        self.bearer = bearer
        super().__init__(("127.0.0.1", port), ModelHandler)
        self.healthy = threading.Event()
        self.healthy.set()
        self.release = threading.Event()
        self.calls_lock = threading.Lock()
        self.calls = 0


if __name__ == "__main__":
    server = ModelServer(9001)
    server.release.set()
    server.serve_forever()
