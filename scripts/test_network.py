"""Control C-09: attack storage from the data network, as a compromised container would.

Run through scripts/test-network.sh.
"""
import socket
import sys

import grpc

GATEWAY, STORE_IP = sys.argv[1], sys.argv[2]
failures = 0


def report(label: str, ok: bool) -> None:
    global failures
    failures += not ok
    print(f"{'PASS' if ok else 'FAIL'}  {label}")


def is_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=3):
            return True
    except OSError:
        return False


def field(number: int, value) -> bytes:
    """Minimal protobuf encoding for short strings and nested messages."""
    data = value.encode() if isinstance(value, str) else value
    return bytes([number << 3 | 2, len(data)]) + data


def forge_admin_identity() -> str:
    """Try to create an admin user on the gateway without any credentials."""
    credential = field(1, "probe-key") + field(2, "probe-secret-not-real")
    identity = field(1, "probe") + field(2, credential) + field(3, "Admin")
    channel = grpc.insecure_channel(f"{GATEWAY}:18333")
    method = channel.unary_unary("/messaging_pb.SeaweedS3IamCache/PutIdentity")
    try:
        method(field(1, identity), timeout=5)
        return "ACCEPTED"
    except grpc.RpcError as error:
        return error.code().name


# Positive control: if this fails, the "refused" results below prove nothing.
report("gateway S3 port 8333 is reachable", is_open(GATEWAY, 8333))

for port in (8888, 9333, 8080, 18888, 19333, 18080):
    report(f"storage internal port {port} is unreachable", not is_open(STORE_IP, port))

for port in (8888, 9101, 8181):
    report(f"gateway port {port} is closed", not is_open(GATEWAY, port))

result = forge_admin_identity()
report(f"forging an admin identity is refused (got {result})", result == "UNAUTHENTICATED")

sys.exit(1 if failures else 0)
