"""Copy a pipeline's event stream into its broker topic, unchanged.

Delivery is at least once: the resume point is saved only after the broker has
acknowledged every event up to it. After a crash some events arrive twice, and
the Silver layer removes them. Event contents are never logged.
"""
import http.client
import json
import os
import random
import signal
import ssl
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

from sse import Event, read_events

COMMIT_EVERY_EVENTS = 500
COMMIT_EVERY_SECONDS = 2
STATS_EVERY_SECONDS = 30
READ_TIMEOUT = 60  # a silent connection is replaced


class DeliveryError(Exception):
    """The broker did not acknowledge. Stop, and resume from the saved point."""


class Stop(BaseException):
    """Raised by SIGTERM so that pending events are flushed before exit."""


def log(message: str) -> None:
    print(f"{datetime.now(timezone.utc):%H:%M:%S} {message}", flush=True)


def lookup(document: dict, dotted: str):
    for key in dotted.split("."):
        document = document.get(key) if isinstance(document, dict) else None
    return document


def classify(event: Event, source: dict) -> tuple[str, str | None, dict | None]:
    """Return (send | drop | reject, key or reason, parsed document)."""
    if event.oversized:
        return "reject", "too_large", None
    try:
        document = json.loads(event.data)
    except (ValueError, RecursionError):
        return "reject", "not_json", None
    key = lookup(document, source["key_field"])
    if any(lookup(document, field) == value for field, value in source.get("drop_if", {}).items()):
        return "drop", None, document
    if not isinstance(key, str) or not 0 < len(key) <= 256:
        return "reject", "no_key", document
    return "send", key, document


class Relay:
    def __init__(self, producer, pipeline: str, source: dict, checkpoint: Path):
        self.producer, self.source, self.checkpoint = producer, source, checkpoint
        self.topic, self.rejects = f"{pipeline}.raw", f"{pipeline}.rejects"
        self.last_id = checkpoint.read_text() if checkpoint.exists() else None
        self.pending_id, self.pending, self.failure = None, 0, None
        self.committed_at = time.monotonic()
        self.counts = Counter()
        self.behind = None

    def delivered(self, error, _message) -> None:
        if error is not None:
            self.failure = error

    def produce(self, topic: str, **message) -> None:
        while True:
            try:
                self.producer.produce(topic, on_delivery=self.delivered, **message)
                return
            except BufferError:  # the local queue is full: wait for the broker
                if self.failure:
                    raise DeliveryError(str(self.failure))
                self.producer.poll(1)

    def handle(self, event: Event) -> None:
        action, detail, document = classify(event, self.source)
        if action == "send":
            self.produce(self.topic, key=detail, value=event.data)
        elif action == "reject":
            self.produce(self.rejects, value=event.data, headers={"reason": detail})
        self.counts[action] += 1
        self.counts["bytes"] += len(event.data)
        sent_at = lookup(document, "meta.dt") if document else None
        if isinstance(sent_at, str):
            try:
                self.behind = time.time() - datetime.fromisoformat(sent_at).timestamp()
            except ValueError:
                pass
        # Only now, after the event is queued, may the resume point move past it.
        self.pending_id = event.id or self.pending_id
        self.pending += 1
        self.producer.poll(0)
        if (self.pending >= COMMIT_EVERY_EVENTS
                or time.monotonic() - self.committed_at >= COMMIT_EVERY_SECONDS):
            self.commit()

    def commit(self) -> None:
        """Wait for every acknowledgement, then save the resume point atomically."""
        remaining = self.producer.flush(35)
        if remaining or self.failure:
            raise DeliveryError(str(self.failure or f"{remaining} events not acknowledged"))
        if self.pending_id and self.pending_id != self.last_id:
            temporary = self.checkpoint.with_suffix(".tmp")
            with temporary.open("w") as file:
                file.write(self.pending_id)
                file.flush()
                os.fsync(file.fileno())
            temporary.replace(self.checkpoint)
            self.last_id = self.pending_id
        self.pending, self.committed_at = 0, time.monotonic()


def open_stream(source: dict, proxy: str, last_id: str | None):
    """HTTPS through the egress proxy, which is the only way out of this container."""
    url = urlsplit(source["url"])
    if url.scheme != "https":
        raise SystemExit("source.url must be https")
    host, port = proxy.rsplit(":", 1)
    connection = http.client.HTTPSConnection(
        host, int(port), timeout=READ_TIMEOUT, context=ssl.create_default_context())
    connection.set_tunnel(url.hostname, 443)
    headers = {"Accept": "text/event-stream", "User-Agent": source["user_agent"]}
    if last_id:
        headers["Last-Event-ID"] = last_id
    path = url.path + (f"?{url.query}" if url.query else "")
    connection.request("GET", path, headers=headers)
    response = connection.getresponse()
    if response.status != 200:
        connection.close()
        raise OSError(f"source answered {response.status} {response.reason}")
    return connection, response


def memory_mb() -> int:
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) // 1024
    except OSError:
        pass
    return 0


def run(relay: Relay, connect, max_bytes: int) -> None:
    delay, reported_at, reported = 1.0, time.monotonic(), Counter()
    while True:
        connection = None
        try:
            connection, response = connect(relay.last_id)
            log("connected" + (" (resuming)" if relay.last_id else " (from now)"))
            for event in read_events(response, max_bytes):
                relay.handle(event)
                delay = 1.0
                elapsed = time.monotonic() - reported_at
                if elapsed >= STATS_EVERY_SECONDS:
                    new = relay.counts - reported
                    behind = "?" if relay.behind is None else f"{relay.behind:.1f}s"
                    log(f"sent {new['send'] / elapsed:.0f}/s, {new['bytes'] / elapsed / 1024:.0f} KB/s, "
                        f"dropped {new['drop']}, rejected {new['reject']}, behind {behind}, "
                        f"memory {memory_mb()} MB")
                    reported, reported_at = relay.counts.copy(), time.monotonic()
            log("source closed the connection")
        except (OSError, http.client.HTTPException) as error:
            log(f"connection failed: {type(error).__name__}: {error}")
        finally:
            if connection:
                connection.close()
        relay.commit()
        time.sleep(delay * random.uniform(0.5, 1.5))
        delay = min(delay * 2, 30.0)


def on_terminate(_signal, _frame):
    raise Stop


def main() -> None:
    # Imported here so the logic above can be tested without these libraries.
    import yaml
    from confluent_kafka import Producer

    env = os.environ
    config = yaml.safe_load(Path("/etc/strata/pipeline.yaml").read_text())
    source = config["source"]
    if source["type"] != "sse":
        raise SystemExit(f"unsupported source type: {source['type']}")
    producer = Producer({
        "bootstrap.servers": env["KAFKA_BROKER"],
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "SCRAM-SHA-256",
        "sasl.username": env["KAFKA_USER"],
        "sasl.password": env["KAFKA_PASSWORD"],
        "client.id": env["KAFKA_USER"],
        "enable.idempotence": True,  # implies acks=all
        "compression.type": "zstd",
        "linger.ms": 50,
        "delivery.timeout.ms": 30000,
        "queue.buffering.max.messages": 10000,
        "queue.buffering.max.kbytes": 32768,
    })
    checkpoint = Path(env["STATE_DIR"]) / "last_event_id"
    relay = Relay(producer, env["PIPELINE"], source, checkpoint)
    signal.signal(signal.SIGTERM, on_terminate)
    try:
        producer.list_topics(relay.topic, timeout=15)  # fail early if the broker is away
        run(relay, lambda last_id: open_stream(source, env["EGRESS_PROXY"], last_id),
            source["max_event_bytes"])
    except Stop:
        relay.commit()
        log("stopped; resume point saved")


if __name__ == "__main__":
    main()
