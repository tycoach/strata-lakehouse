"""Give every pipeline its own topic, producer login and consumer login. Safe to rerun.

  <name>_producer  may write to topics starting "<name>."   (it faces the internet)
  <name>_consumer  may read them, with groups "<name>."     (Spark)
"""
import secrets

import polaris as p
from streaming import account, rpk

# 24 hours, and at most 1 GiB per partition, so a runaway producer cannot fill the disk.
TOPIC_CONFIG = ["-c", "retention.ms=86400000", "-c", "retention.bytes=1073741824"]


def admin(args: list[str]) -> str:
    code, output = rpk(args, "admin", p.load_env()["KAFKA_ADMIN_PASSWORD"])
    if code != 0 or "AUTHORIZATION_FAILED" in output:
        raise SystemExit(f"rpk {' '.join(args[:3])} failed:\n{output}")
    return output


def ensure_user(user: str, env_key: str) -> None:
    env = p.load_env()
    if not env.get(env_key):
        p.save_env({env_key: secrets.token_hex(24)})
        env = p.load_env()
    password = env[env_key]
    admin_password = env["KAFKA_ADMIN_PASSWORD"]
    code, _ = rpk(["security", "user", "create", user, "-p", password,
                   "--mechanism", "SCRAM-SHA-256"], "admin", admin_password)
    if code != 0:  # already there: make its password match .env
        admin(["security", "user", "update", user, "--new-password", password,
               "--mechanism", "SCRAM-SHA-256"])


def allow(user: str, operations: list[str], resources: list[str]) -> None:
    args = ["security", "acl", "create", "--allow-principal", f"User:{user}",
            "--resource-pattern-type", "prefixed", *resources]
    for operation in operations:
        args += ["--operation", operation]
    admin(args)


def write_producer_env(name: str, user: str, password: str) -> None:
    """The only secrets a pipeline's producer receives: a write-only broker login."""
    folder = p.ROOT_DIR / "secrets" / "pipelines"
    folder.mkdir(parents=True, exist_ok=True)
    folder.parent.chmod(0o700)
    path = folder / f"{name}.producer.env"
    path.touch(mode=0o600)
    path.write_text(f"PIPELINE={name}\nKAFKA_USER={user}\nKAFKA_PASSWORD={password}\n")


def write_consumer_env(name: str, user: str, password: str) -> None:
    """The broker login a pipeline's Spark jobs use: read its own topics only."""
    folder = p.ROOT_DIR / "secrets" / "pipelines"
    folder.mkdir(parents=True, exist_ok=True)
    folder.parent.chmod(0o700)
    path = folder / f"{name}.kafka.env"
    path.touch(mode=0o600)
    path.write_text(f"KAFKA_USER={user}\nKAFKA_PASSWORD={password}\n")


def main() -> None:
    for name in p.pipelines():
        producer, producer_key = account(name, "producer")
        consumer, consumer_key = account(name, "consumer")
        # .rejects holds events the producer could not accept, for inspection.
        for topic, partitions in ((f"{name}.raw", "3"), (f"{name}.rejects", "1")):
            admin(["topic", "create", topic, "-p", partitions, "-r", "1",
                   "--if-not-exists", *TOPIC_CONFIG])
        ensure_user(producer, producer_key)
        ensure_user(consumer, consumer_key)
        allow(producer, ["write", "describe"], ["--topic", f"{name}."])
        allow(consumer, ["read", "describe"], ["--topic", f"{name}.", "--group", f"{name}."])
        write_consumer_env(name, consumer, p.load_env()[consumer_key])
        if p.egress_hosts(name):
            write_producer_env(name, producer, p.load_env()[producer_key])
        print(f"streaming ready: {name}.raw")


if __name__ == "__main__":
    main()
