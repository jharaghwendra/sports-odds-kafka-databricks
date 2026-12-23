"""The OutgoingRecord class: one Kafka message waiting to be sent."""

from __future__ import annotations

import json
from dataclasses import dataclass, field


@dataclass
class OutgoingRecord:
    """One Kafka message: where it goes, its key, and its JSON payload.

    ``faults`` lists any data-quality problems injected on purpose (for testing
    the pipeline). They are sent as a Kafka header, never inside the payload.

    ``raw_text`` is only used for the ``invalid_json`` fault: it holds broken
    text that is sent instead of the payload.
    """

    topic: str
    key: str
    payload: dict
    faults: list[str] = field(default_factory=list)
    raw_text: str | None = None

    def value_text(self) -> str:
        """Return the exact text that will be sent as the Kafka message value."""
        if self.raw_text is not None:
            return self.raw_text
        return json.dumps(self.payload, separators=(",", ":"))
