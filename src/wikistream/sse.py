"""Minimal Server-Sent Events parser (the format of Wikimedia EventStreams).

An event is a block of `field: value` lines ended by a blank line. Only `id` and
`data` matter here; multi-line `data` is joined with newlines, comments (`:`) ignored.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass


@dataclass(frozen=True)
class SseEvent:
    data: str
    id: str | None = None
    event: str = "message"


def parse_sse(lines: Iterable[str]) -> Iterator[SseEvent]:
    data: list[str] = []
    event_id: str | None = None
    event_type = "message"
    for raw in lines:
        line = raw.rstrip("\r\n")
        if not line:
            if data:
                yield SseEvent("\n".join(data), event_id, event_type)
            data, event_id, event_type = [], None, "message"
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if field == "data":
            data.append(value)
        elif field == "id":
            event_id = value
        elif field == "event":
            event_type = value
    if data:  # stream closed without a trailing blank line
        yield SseEvent("\n".join(data), event_id, event_type)
