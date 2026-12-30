"""Run rpk inside the broker container as a chosen account. Shared by the streaming scripts."""
import os
import subprocess

import polaris as p


def rpk(args: list[str], user: str, password: str, stdin: str = "") -> tuple[int, str]:
    """Return (exit code, stdout and stderr). The login travels as environment variables."""
    command = ["docker", "compose", "exec", "-T", "-e", "RPK_USER", "-e", "RPK_PASS",
               "redpanda", "timeout", "20", "rpk", *args]
    result = subprocess.run(
        command, input=stdin, capture_output=True, text=True, cwd=p.ROOT_DIR, timeout=90,
        env={**os.environ, "RPK_USER": user, "RPK_PASS": password},
    )
    return result.returncode, result.stdout + result.stderr


def account(pipeline: str, role: str) -> tuple[str, str]:
    """(user name, .env key holding its password) for a pipeline's producer or consumer."""
    return f"{pipeline}_{role}", f"KAFKA_{pipeline.upper()}_{role.upper()}_PASSWORD"
