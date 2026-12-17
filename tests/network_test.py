"""Run isolated Docker peers. No published ports, remote model calls or host credentials."""
import json
import os
import subprocess
import sys
import time
import uuid
from contextlib import ExitStack
from pathlib import Path

IMAGE = os.environ.get("FG_BUILD_IMAGE", "flowgate-integration:local")
ROOT = Path(__file__).resolve().parents[1]


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=150).strip()


def cleanup(*args):
    subprocess.run(["docker", *args], check=False, stdout=subprocess.DEVNULL, timeout=30)


def address(container):
    return docker("inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                  container)


def start(container, command, **env):
    options = [arg for k, v in env.items() for arg in ("-e", f"{k}={v}")]
    docker("exec", "-d", *options, container, "sh", "-ec", command)


def verify(container, expected):
    docker("exec", container, "python3", "tests/network_test.py", "--verify", str(expected))


def probe(expected):
    # Run inside each gateway's own network namespace.
    from control_test import wait_for
    from integration import request

    def ready():
        with request({"max_tokens": 20}) as response:
            return response.status == 200 and json.load(response)["replica"] == expected

    wait_for(ready, 18)


def configure_tls(gateways, controllers):
    # Only public certificates cross container boundaries. Private keys are ephemeral.
    for group, role in [(gateways, "clientAuth"), (controllers, "serverAuth")]:
        for peer in group:
            docker("exec", peer, "python3", "tests/tls_fixture.py", address(peer), role)
    for group, trusted in [(gateways, controllers), (controllers, gateways)]:
        pem = "".join(docker("exec", c, "cat", "/tmp/rpc.crt") + "\n" for c in trusted)
        for peer in group:
            subprocess.run(["docker", "exec", "-i", peer, "sh", "-ec", "cat > /tmp/trust.pem"],
                           input=pem, text=True, check=True, timeout=10)
    return dict(FG_RPC_KEY_FILE="/tmp/rpc.key", FG_RPC_CERT_FILE="/tmp/rpc.crt",
                FG_RPC_CA_FILE="/tmp/trust.pem")


def run(stack):
    name = "fg-" + uuid.uuid4().hex
    volume = docker("volume", "create", name)
    stack.callback(cleanup, "volume", "rm", volume)
    source = f"type=bind,source={ROOT},target=/src,readonly"
    binaries = f"type=volume,source={volume},target=/out"
    docker("run", "--rm", "--network", "none", "--mount", source, "--mount", binaries, IMAGE,
           "sh", "-ec", "cmake -G Ninja -S . -B /tmp/build -DBUILD_TESTING=OFF "
           "-DFLOWGATE_ZK=ON -DFLOWGATE_REDIS=ON -DCMAKE_BUILD_TYPE=Release && "
           "cmake --build /tmp/build -j4 --target flowgate flow-controller && "
           "cp /tmp/build/flowgate /tmp/build/flow-controller /out/")
    network = docker("network", "create", "--internal", name)
    stack.callback(cleanup, "network", "rm", network)

    def launch(*args):
        container = docker("run", "-d", "--network", network, *args)
        stack.callback(cleanup, "rm", "-f", container)
        return container

    def peer():
        return launch("--mount", source, "--mount", binaries + ",readonly", IMAGE, "sleep", "240")

    zk = launch("-e", "ZOO_ADMINSERVER_ENABLED=false", "zookeeper:3.9.3")
    redis = launch(IMAGE, "redis-server", "--bind", "0.0.0.0", "--requirepass",
                   "fixture-password", "--save", "", "--appendonly", "no")
    gateways = [peer(), peer()]
    primary, standby, unlisted = peer(), peer(), peer()
    tls = configure_tls(gateways, [primary, standby, unlisted])
    zk_address = address(zk) + ":2181"
    allowed = ",".join(map(address, gateways))
    for controller, routes in [(primary, "2 1"), (standby, "1 0"), (unlisted, "99 0")]:
        start(controller, 'echo "$ROUTES" > /tmp/routes; echo $$ > /tmp/pid; '
              'exec /out/flow-controller 9100 --routes /tmp/routes > /tmp/log 2>&1',
              ROUTES=routes, FG_CONTROL_BIND=address(controller), FG_GATEWAY_IPS=allowed,
              FG_ZOOKEEPER=zk_address, **tls)
    peers = ",".join(address(c) + ":9100" for c in (primary, standby))
    for index, gateway in enumerate(gateways):
        for port in (9001, 9002):
            start(gateway, f"""cd tests; exec python3 -c 'from mock_server import ModelServer;
s = ModelServer({port}); s.release.set(); s.serve_forever()'""")
        start(gateway, "exec /out/flowgate > /tmp/log 2>&1", FG_NODE=f"node{index}",
              FG_CONTROL_PEERS=peers, FG_ZOOKEEPER=zk_address, FG_CHAT_KEY="chat",
              FG_BATCH_KEY="batch", FG_UPSTREAM_KEY="mock-upstream", FG_BACKUP_KEY="mock-upstream",
              FG_BACKUP="http://127.0.0.1:9002/v1/chat/completions", NO_PROXY="127.0.0.1",
              FG_REDIS_HOST=address(redis), FG_REDIS_PORT="6379",
              FG_REDIS_PASSWORD="fixture-password", FG_CLUSTER_CONCURRENCY="4", FG_RPM="500", **tls)
    try:
        for gateway in gateways:
            verify(gateway, 9002)
        # Both gateways must have synchronized with both listed peers before failover.
        for _ in range(20):
            logs = [docker("exec", c, "cat", "/tmp/log") for c in (primary, standby)]
            if all(any(f"node=node{i} " in line and "applied_revision=2" in line
                       for line in log.splitlines()) for log in logs for i in range(2)):
                break
            time.sleep(0.3)
        else:
            raise AssertionError("missing RPC acknowledgement")
        if "node=node" in docker("exec", unlisted, "cat", "/tmp/log"):
            raise AssertionError("unlisted controller received node state")
        # A controller is not on the gateway source allowlist. The server must close the socket.
        docker("exec", unlisted, "python3", "-c",
               "import socket, sys; s = socket.create_connection((sys.argv[1], 9100), 2); "
               "sys.exit(1 if s.recv(1) else 0)", address(primary))
        docker("stop", "--time", "1", primary)
        for gateway in gateways:
            verify(gateway, 9002)
        docker("exec", standby, "sh", "-ec",
               'echo "3 0" > /tmp/routes; kill -HUP "$(cat /tmp/pid)"')
        for gateway in gateways:
            verify(gateway, 9001)
        print("two gateways, mTLS, independent controllers, allowlist, failover and remote Redis passed")
    except Exception:
        for container in [*gateways, standby, unlisted]:
            print(docker("exec", container, "tail", "-20", "/tmp/log"), file=sys.stderr)
        raise


if __name__ == "__main__":
    if sys.argv[1:2] == ["--verify"]:
        probe(int(sys.argv[2]))
    else:
        with ExitStack() as resources:
            run(resources)
