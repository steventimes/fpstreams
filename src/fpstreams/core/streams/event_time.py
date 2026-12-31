"""Explicit event-time control values used by asynchronous window operators."""

from __future__ import annotations

from dataclasses import dataclass
from operator import index


@dataclass(frozen=True, slots=True)
class Watermark:
    """Advance event-time progress to an integer timestamp in the stream's time unit."""

    timestamp: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "timestamp", index(self.timestamp))
