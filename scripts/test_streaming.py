"""Control C-10: each pipeline's broker logins reach its own topics and nothing else."""
import sys

import polaris as p
from streaming import account, rpk

# Only a permission or login error counts as refused. Timeouts and typos must not pass.
DENIED = ("AUTHORIZATION_FAILED", "SASL_AUTHENTICATION_FAILED", "Forbidden")
failures = 0


def report(ok: bool, label: str, output: str) -> None:
    global failures
    failures += not ok
    lines = output.strip().splitlines()
    detail = "" if ok else f" | {lines[-1][:200] if lines else 'no output within 20s'}"
    print(f"{'PASS' if ok else 'FAIL'}  {label}{detail}", flush=True)


def allowed(label: str, expected: str, args: list[str], login: tuple, stdin: str = "") -> None:
    code, output = rpk(args, *login, stdin=stdin)
    report(code == 0 and expected in output, label, output)


def refused(label: str, args: list[str], login: tuple, stdin: str = "") -> None:
    _, output = rpk(args, *login, stdin=stdin)
    report(any(word in output for word in DENIED), label, output)


def main() -> None:
    env = p.load_env()
    names = p.pipelines()
    if len(names) < 2:
        raise SystemExit("Need at least two pipelines to test isolation.")

    for name in names:
        other = next(n for n in names if n != name)
        producer, producer_key = account(name, "producer")
        consumer, consumer_key = account(name, "consumer")
        send = (producer, env[producer_key])
        receive = (consumer, env[consumer_key])
        mine, theirs = f"{name}.raw", f"{other}.raw"
        read = ["topic", "consume", "-n", "1", "-o", "start"]

        # Positive controls first: without them a broken broker would look secure.
        allowed(f"{name} producer writes its topic", "Produced to partition",
                ["topic", "produce", mine], send, stdin="probe\n")
        allowed(f"{name} consumer reads its topic", "probe",
                [*read, mine, "-g", f"{name}.test"], receive)

        refused(f"{name} producer writes {other}'s topic",
                ["topic", "produce", theirs], send, stdin="intruder\n")
        refused(f"{name} producer reads its own topic (write only)", [*read, mine], send)
        refused(f"{name} consumer writes its own topic (read only)",
                ["topic", "produce", mine], receive, stdin="intruder\n")
        refused(f"{name} consumer reads {other}'s topic", [*read, theirs], receive)
        refused(f"{name} consumer uses {other}'s group",
                [*read, mine, "-g", f"{other}.test"], receive)
        refused(f"{name} producer creates a topic", ["topic", "create", f"{name}.extra"], send)
        refused(f"{name} consumer creates an account",
                ["security", "user", "create", "intruder", "-p", "not-a-real-password"], receive)
        refused(f"{name} producer with a wrong password",
                ["topic", "list"], (producer, "wrong-password"))

    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
