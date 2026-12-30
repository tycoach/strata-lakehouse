"""Server-Sent Events reader with a size limit on everything the server sends."""
from collections.abc import Iterator
from dataclasses import dataclass

MAX_ID_BYTES = 4096
PREVIEW_BYTES = 1024  # all that is kept of an event that is too large


@dataclass
class Event:
    id: str | None
    data: bytes
    oversized: bool = False


def read_events(stream, max_bytes: int) -> Iterator[Event]:
    """Yield events until the stream ends. An unfinished last event is dropped."""
    parts: list[bytes] = []
    size, oversized, event_id = 0, False, None
    while True:
        line = stream.readline(max_bytes + 16)  # room for the "data: " prefix
        if not line:
            return
        if not line.endswith(b"\n"):
            if len(line) < max_bytes + 16:
                return  # cut off mid-line
            # Throw away the rest of the line without holding it in memory.
            oversized = True
            parts = parts or [line[5:PREVIEW_BYTES].lstrip()]
            while not line.endswith(b"\n"):
                line = stream.readline(65536)
                if not line:
                    return
            continue
        line = line.rstrip(b"\r\n")
        if not line:  # a blank line ends the event
            if parts or oversized:
                data = b"\n".join(parts)
                yield Event(event_id, data[:PREVIEW_BYTES] if oversized else data, oversized)
            parts, size, oversized = [], 0, False
            continue
        field, _, value = line.partition(b":")  # lines starting ":" are comments
        value = value.removeprefix(b" ")
        if field == b"data" and not oversized:
            size += len(value)
            if size > max_bytes:
                oversized = True
                parts = [b"\n".join([*parts, value])[:PREVIEW_BYTES]]
            else:
                parts.append(value)
        elif field == b"id" and len(value) <= MAX_ID_BYTES and b"\0" not in value:
            event_id = value.decode(errors="replace")
