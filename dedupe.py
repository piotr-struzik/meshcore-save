import hashlib
import time

from models import MeshCoreMessage


class MessageDeduper:
    def __init__(self, ttl_seconds: int = 3600):
        self.ttl_seconds = ttl_seconds
        self.seen: dict[str, float] = {}

    def _cleanup(self) -> None:
        now = time.time()
        expired = [
            key
            for key, seen_at in self.seen.items()
            if now - seen_at > self.ttl_seconds
        ]

        for key in expired:
            del self.seen[key]

    def message_key(self, message: MeshCoreMessage) -> str:
        raw_payload = message.raw.get("raw_payload", {})

        unique_string = "|".join(
            [
                str(message.channel_idx),
                str(raw_payload.get("sender_timestamp")),
                str(message.sender),
                str(message.text),
            ]
        )

        return hashlib.sha256(unique_string.encode("utf-8")).hexdigest()

    def is_duplicate(self, message: MeshCoreMessage) -> bool:
        self._cleanup()

        key = self.message_key(message)

        if key in self.seen:
            return True

        self.seen[key] = time.time()
        return False
