"""Create a one-day, self-signed test identity inside the peer's temporary directory."""
import subprocess
import sys
from pathlib import Path


def identity(root, name, ip, role):
    key = root / (name + ".key")
    cert = root / (name + ".crt")
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt",
                    "ec_paramgen_curve:P-256", "-nodes", "-days", "1", "-keyout", key,
                    "-out", cert, "-subj", "/CN=" + name, "-addext", "subjectAltName=IP:" + ip,
                    "-addext", "basicConstraints=critical,CA:FALSE",
                    "-addext", "extendedKeyUsage=" + role], check=True, stderr=subprocess.PIPE)
    return dict(FG_RPC_KEY_FILE=str(key), FG_RPC_CERT_FILE=str(cert))


if __name__ == "__main__":
    identity(Path("/tmp"), "rpc", sys.argv[1], sys.argv[2])
