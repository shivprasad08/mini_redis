"""The per-node records of a Chandy-Lamport snapshot (moved out of ``snapshot.py``)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any


@dataclass
class _Channel:
    """Incoming channel sender -> this node."""

    recording: bool = False
    marker_received: bool = False
    messages: list[dict[str, Any]] = field(default_factory=list)
    duplicate_markers: int = 0
    opened_after_link_seq: int = 0  # the sender's last message delivered before this node recorded
    marker_link_seq: int = 0  # the closing marker's position on the link


@dataclass
class _LocalSnapshot:
    snapshot_id: str
    initiator: str
    created_monotonic: float
    channels: dict[str, _Channel]
    recorded: asyncio.Event = field(default_factory=asyncio.Event)
    done: asyncio.Event = field(default_factory=asyncio.Event)
    state: dict[str, Any] | None = None
    recorded_epoch: int | None = None
    recorded_at_ms: int = 0
    errors: list[str] = field(default_factory=list)

    def check_done(self) -> None:
        if self.state is not None and all(ch.marker_received for ch in self.channels.values()):
            self.done.set()
