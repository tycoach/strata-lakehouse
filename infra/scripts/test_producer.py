"""Producer logic and egress rules. Needs no running services or extra libraries."""
import io
import sys
import tempfile
from pathlib import Path

import network_config as n
import polaris as p

sys.path.insert(0, str(p.ROOT_DIR / "core"))
import producer as pr  # noqa: E402
from sse import Event, read_events  # noqa: E402

failures = 0
SOURCE = {"key_field": "meta.id", "drop_if": {"meta.domain": "canary"}}


def report(ok: bool, label: str) -> None:
    global failures
    failures += not ok
    print(f"{'PASS' if ok else 'FAIL'}  {label}")


class FakeBroker:
    def __init__(self):
        self.sent, self.refuse = [], False

    def produce(self, topic, on_delivery, **message):
        self.sent.append((topic, message))
        self.callback = on_delivery

    def poll(self, _timeout):
        pass

    def flush(self, _timeout):
        if self.refuse:
            self.callback("broker refused", None)
        return 0


def event(number: int, body: str) -> Event:
    return Event(f"id-{number}", body.encode())


def good(number: int) -> Event:
    return event(number, f'{{"meta": {{"id": "e{number}", "domain": "x.org"}}}}')


def main() -> None:
    stream = (b":ok\n\nevent: message\nid: 1\ndata: {\"a\":1}\n\n"
              b"id: 2\ndata: " + b"x" * 5000 + b"\n\ndata: a\ndata: b\r\n\r\nid: 3\ndata: cut")
    events = list(read_events(io.BytesIO(stream), 100))
    report([e.data for e in events if not e.oversized] == [b'{"a":1}', b"a\nb"],
           "events are read, comments and an unfinished event are not")
    big = events[1]
    report(big.oversized and big.id == "2" and len(big.data) <= 1024,
           "an oversized event is flagged and only a preview is kept")
    many = b"data: " + b"y" * 60 + b"\n"
    report(next(read_events(io.BytesIO(many * 3 + b"\n"), 100)).oversized,
           "many small lines cannot exceed the limit either")

    with tempfile.TemporaryDirectory() as folder:
        checkpoint, broker = Path(folder) / "id", FakeBroker()
        relay = pr.Relay(broker, "demo", SOURCE, checkpoint)
        relay.handle(good(1))
        report(not checkpoint.exists(), "resume point is not saved before acknowledgement")
        relay.commit()
        report(checkpoint.read_text() == "id-1", "resume point is saved after acknowledgement")

        relay.handle(event(2, '{"meta": {"id": "c", "domain": "canary"}}'))
        relay.handle(event(3, "not json"))
        relay.handle(event(4, '{"meta": {}}'))
        relay.handle(event(5, "[" * 100000))
        relay.commit()
        topics = [topic for topic, _ in broker.sent]
        report(topics == ["demo.raw", "demo.rejects", "demo.rejects", "demo.rejects"],
               "test events are dropped, bad events go to the rejects topic")
        report(broker.sent[0][1]["value"] == good(1).data, "events are stored unchanged")

        broker.refuse = True
        relay.handle(good(6))
        try:
            relay.commit()
            stopped = False
        except pr.DeliveryError:
            stopped = True
        report(stopped and checkpoint.read_text() == "id-5",
               "a refused event stops the producer and keeps the old resume point")
        report(pr.Relay(broker, "demo", SOURCE, checkpoint).last_id == "id-5",
               "a restart resumes from the saved point")

    rules = n.proxy_config(["a.example.org"])
    report(rules.index("deny !allowed") < rules.index("deny private") < rules.index("allow all"),
           "proxy refuses before it allows")
    built = n.build({"one": ["a.example.org"], "two": []})
    report("egress-one" in built["services"] and "egress-two" not in built["services"],
           "only a pipeline that declares hosts gets a proxy")
    report(built["services"]["polaris"]["networks"] == ["pipe_one", "pipe_two"]
           and "ingest_one" in built["services"]["redpanda"]["networks"],
           "the producer's network reaches the broker but not the catalog")
    internal = {key for key, value in built["networks"].items() if not value["internal"]}
    report(internal == {"out_one"}, "only the proxy's own network has internet")

    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
