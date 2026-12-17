"""Exercise both ends of RPC TLS with disposable per-peer test certificates."""
import os
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path

from control_test import get_replica, run_process, start_model, unused_port, wait_for
from integration import ROUTE
from tls_fixture import identity

LOCAL = "127.0.0.1"


def report():
    proto = Path(__file__).resolve().parents[1] / "src/rpc"

    def encode(schema, message, fields):
        return subprocess.check_output(["protoc", "--encode=" + message, schema],
                                       input=fields.encode(), cwd=proto)

    body = encode("control.proto", "flowgate.rpc.Report", 'node: "fixture"')
    header = encode("Krpcheader.proto", "Krpc.RpcHeader",
                    'service_name: "GatewayControl" method_name: "Sync" '
                    f'args_size: {len(body)} request_id: 1 version: 1')
    return struct.pack("!II", 4 + len(header) + len(body), len(header)) + header + body


def probe(port, ca, credentials, frame):
    ctx = ssl.create_default_context(cafile=ca)
    if credentials:
        ctx.load_cert_chain(credentials["FG_RPC_CERT_FILE"], credentials["FG_RPC_KEY_FILE"])
    with socket.create_connection((LOCAL, port), timeout=2) as sock:
        try:
            with ctx.wrap_socket(sock, server_hostname=LOCAL) as conn:
                # Fragment a frame over TLS records and coalesce the following frame.
                conn.sendall(frame[:3])
                conn.sendall(frame[3:] + frame)
                return bool(conn.recv(1024))
        except ssl.SSLCertVerificationError:
            raise
        except (ssl.SSLError, ConnectionError):
            return False


def main():
    gateway, controller = sys.argv[1:]
    with ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        server = identity(root, "server", LOCAL, "serverAuth")
        client = identity(root, "client", LOCAL, "clientAuth")
        wrong = identity(root, "wrong", "192.0.2.1", "clientAuth")
        unknown = identity(root, "unknown", LOCAL, "clientAuth")
        trust = root / "trusted.crt"
        trust.write_bytes((root / "client.crt").read_bytes() + (root / "wrong.crt").read_bytes())
        server_env = dict(os.environ, **server, FG_RPC_CA_FILE=str(trust))
        port = str(unused_port())
        command = [controller, port, "7", "1"]
        for invalid in [dict(FG_RPC_CERT_FILE=server["FG_RPC_CERT_FILE"]),
                        dict(FG_CONTROL_BIND="192.0.2.2", FG_GATEWAY_IPS=LOCAL),
                        dict(server_env, FG_RPC_KEY_FILE=client["FG_RPC_KEY_FILE"])]:
            assert subprocess.run(command, env=invalid, timeout=3).returncode == 2

        logs = root / "controller.log"
        record = stack.enter_context(logs.open("w"))
        run_process(stack, command, env=server_env, stdout=record, stderr=record)
        frame = report()
        ca = server["FG_RPC_CERT_FILE"]
        wait_for(lambda: probe(port, ca, client, frame))
        wait_for(lambda: logs.read_text().count("node=fixture ") == 2)
        for invalid in [None, wrong, unknown]:
            assert not probe(port, ca, invalid, frame)
        with socket.create_connection((LOCAL, port), timeout=2) as raw:
            raw.sendall(frame)
            assert not raw.recv(1)
        assert logs.read_text().count("node=fixture ") == 2

        first, second = start_model(stack), start_model(stack)
        env = dict(os.environ, **client, FG_RPC_CA_FILE=ca, FG_CONTROL_PORT=port,
                   FG_CHAT_KEY="chat", FG_BATCH_KEY="batch", FG_UPSTREAM_KEY="mock-upstream",
                   FG_BACKUP_KEY="mock-upstream", FG_UPSTREAM=f"http://{LOCAL}:{first}{ROUTE}",
                   FG_BACKUP=f"http://{LOCAL}:{second}{ROUTE}", NO_PROXY=LOCAL)
        # Even a trusted controller must own the IP to which the gateway connected.
        invalid_server = identity(root, "misbound", "192.0.2.3", "serverAuth")
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(invalid_server["FG_RPC_CERT_FILE"], invalid_server["FG_RPC_KEY_FILE"])
        with socket.create_server((LOCAL, 0)) as listener:
            listener.settimeout(4)
            invalid_env = dict(env, FG_CONTROL_PORT=str(listener.getsockname()[1]),
                               FG_RPC_CA_FILE=invalid_server["FG_RPC_CERT_FILE"])
            rejected = run_process(stack, [gateway], env=invalid_env)
            raw, _ = listener.accept()
            with raw:
                raw.settimeout(3)
                try:
                    with ctx.wrap_socket(raw, server_side=True) as tls:
                        raise AssertionError("accepted a controller with mismatched IP")
                except (ssl.SSLError, ConnectionError):
                    pass
            assert rejected.poll() is None
            rejected.terminate()
            rejected.wait(3)
        run_process(stack, [gateway], env=env)
        wait_for(lambda: "applied_revision=7" in logs.read_text())
        assert get_replica() == second
        print("RPC mutual TLS, fragmented frames, invalid identities and plaintext rejection passed")


if __name__ == "__main__":
    main()
