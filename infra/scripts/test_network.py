"""Controls C-09 and C-10: attack storage and the broker from the data network, without
credentials, as a compromised container would.

Run through infra/scripts/test-network.sh.
"""
import socket
import struct
import sys

import grpc

GATEWAY, STORE_IP, BROKER = sys.argv[1:4]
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


def kafka_answers(api_key: int, version: int, body: bytes) -> bool:
    """Send one Kafka request with no login. True if the broker sends back a response."""
    client = b"probe"
    header = struct.pack(">hhih", api_key, version, 1, len(client)) + client
    try:
        with socket.create_connection((BROKER, 9092), timeout=5) as connection:
            connection.sendall(struct.pack(">i", len(header + body)) + header + body)
            return len(connection.recv(4)) == 4
    except OSError:
        return False


def admin_api_status() -> str:
    """Ask the broker's admin API for its user list without logging in."""
    try:
        with socket.create_connection((BROKER, 9644), timeout=5) as connection:
            connection.sendall(
                f"GET /v1/security/users HTTP/1.1\r\nHost: {BROKER}\r\nConnection: close\r\n\r\n"
                .encode())
            return connection.recv(64).split(b" ")[1].decode()
    except (OSError, IndexError):
        return "no response"


# Positive control: if this fails, the "refused" results below prove nothing.
report("gateway S3 port 8333 is reachable", is_open(GATEWAY, 8333))

for port in (8888, 9333, 8080, 18888, 19333, 18080):
    report(f"storage internal port {port} is unreachable", not is_open(STORE_IP, port))

for port in (8888, 9101, 8181):
    report(f"gateway port {port} is closed", not is_open(GATEWAY, port))

result = forge_admin_identity()
report(f"forging an admin identity is refused (got {result})", result == "UNAUTHENTICATED")

# ApiVersions is allowed before login: the control proving this probe speaks Kafka.
report("broker port 9092 speaks Kafka", kafka_answers(18, 0, b""))
# Metadata (list every topic) must not be answered without a login.
report("broker refuses to list topics without a login",
       not kafka_answers(3, 1, struct.pack(">i", -1)))
status = admin_api_status()
report(f"broker admin API refuses anonymous requests (got {status})", status in ("401", "403"))
for port, service in ((8081, "schema registry"), (8082, "HTTP proxy"), (33145, "internal RPC")):
    report(f"broker {service} port {port} is unreachable", not is_open(BROKER, port))

sys.exit(1 if failures else 0)
