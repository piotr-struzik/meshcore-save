from dataclasses import dataclass
from typing import Any


@dataclass
class MeshCoreMessage:
    event_type: str
    text: str
    sender: str
    received_at: str | None
    channel_idx: int | None
    raw: dict[str, Any]


def parse_meshcore_event(event: dict[str, Any]) -> MeshCoreMessage:
    raw_payload = event.get("raw_payload", {})

    text = event.get("text") or raw_payload.get("text") or ""
    sender = event.get("sender") or "unknown"

    channel_idx = raw_payload.get("channel_idx")
    if channel_idx is not None:
        channel_idx = int(channel_idx)

    return MeshCoreMessage(
        event_type=event.get("event_type", ""),
        text=text,
        sender=sender,
        received_at=event.get("received_at"),
        channel_idx=channel_idx,
        raw=event,
    )
