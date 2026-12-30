"""Control C-04: from inside a job container, only the shared services are reachable.

Run through infra/scripts/test-segmentation.sh.
Arguments: any number of allow=host:port and deny:label=host:port.
"""
import socket
import sys


def is_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=3):
            return True
    except OSError:
        return False


def main() -> None:
    failures = 0
    for argument in sys.argv[1:]:
        rule, target = argument.split("=", 1)
        expected, _, label = rule.partition(":")
        host, port = target.rsplit(":", 1)
        ok = is_open(host, int(port)) == (expected == "allow")
        failures += not ok
        verb = "can reach" if expected == "allow" else "cannot reach"
        print(f"{'PASS' if ok else 'FAIL'}  {verb} {label or target}", flush=True)
    sys.exit(1 if failures or len(sys.argv) < 2 else 0)


if __name__ == "__main__":
    main()
