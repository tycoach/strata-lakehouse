"""Control C-13: from a producer container, the only way out is HTTPS to declared hosts.

Run through infra/scripts/test-egress.sh. Arguments: database address, then allowed hosts.
"""
import os
import socket
import sys
from pathlib import Path

failures = 0


def report(label: str, ok: bool, detail: str = "") -> None:
    global failures
    failures += not ok
    print(f"{'PASS' if ok else 'FAIL'}  {label}" + (f" (got {detail})" if detail and not ok else ""),
          flush=True)


def is_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=3):
            return True
    except OSError:
        return False


def ask_proxy(request_line: str) -> str:
    """Send one request to the proxy and return the status code it answers with."""
    host, port = os.environ["EGRESS_PROXY"].rsplit(":", 1)
    try:
        with socket.create_connection((host, int(port)), timeout=15) as connection:
            connection.sendall(f"{request_line} HTTP/1.1\r\nHost: probe\r\n\r\n".encode())
            return connection.recv(64).split(b" ")[1].decode()
    except (OSError, IndexError):
        return "no response"


def main() -> None:
    database_ip, allowed = sys.argv[1], sys.argv[2:]

    # Positive controls: without them a dead proxy would look secure.
    for host in allowed:
        status = ask_proxy(f"CONNECT {host}:443")
        report(f"proxy tunnels to {host}", status == "200", status)
    report("broker is reachable", is_open("redpanda", 9092))

    refused = [
        ("an undeclared host", "CONNECT example.com:443"),
        ("another port on a declared host", f"CONNECT {allowed[0]}:80"),
        ("unencrypted HTTP", f"GET http://{allowed[0]}/"),
        ("a bare internet address", "CONNECT 1.1.1.1:443"),
        ("the Docker host", "CONNECT host.docker.internal:443"),
        ("the broker", "CONNECT redpanda:9092"),
        ("the database", f"CONNECT {database_ip}:5432"),
    ]
    for label, request_line in refused:
        status = ask_proxy(request_line)
        report(f"proxy refuses {label}", status == "403", status)

    for label, host, port in (("the internet directly", "1.1.1.1", 443),
                              ("storage", "s3", 8333), ("the catalog", "polaris", 8181),
                              ("the database", database_ip, 5432)):
        report(f"cannot reach {label}", not is_open(host, port))

    status = dict(line.split(":\t", 1) for line in Path("/proc/self/status").read_text().splitlines()
                  if ":\t" in line)
    report("producer does not run as root", os.getuid() != 0)
    report("producer has no Linux capabilities", int(status["CapEff"], 16) == 0)
    report("producer cannot gain privileges", status["NoNewPrivs"].strip() == "1")
    for folder in ("/usr/local/lib", "/opt/work/core", "/etc/strata"):
        report(f"cannot write to {folder}", not os.access(folder, os.W_OK))

    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
