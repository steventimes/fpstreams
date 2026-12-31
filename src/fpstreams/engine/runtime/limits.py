"""Hard limits enforced by query-owned runtime components."""

from __future__ import annotations

from dataclasses import dataclass
from operator import index


@dataclass(frozen=True, slots=True)
class QueryLimits:
    """Upper bounds enforced by query-owned runtime components."""

    max_tasks: int = 1024
    max_open_files: int = 64
    max_working_memory_bytes: int | None = None
    max_spill_bytes: int | None = None

    def __post_init__(self) -> None:
        max_tasks = index(self.max_tasks)
        if max_tasks < 1:
            raise ValueError("max_tasks must be at least 1")
        max_open_files = index(self.max_open_files)
        if max_open_files < 1:
            raise ValueError("max_open_files must be at least 1")
        object.__setattr__(self, "max_tasks", max_tasks)
        object.__setattr__(self, "max_open_files", max_open_files)
        if self.max_working_memory_bytes is not None:
            memory = index(self.max_working_memory_bytes)
            if memory < 1:
                raise ValueError("max_working_memory_bytes must be positive")
            object.__setattr__(self, "max_working_memory_bytes", memory)
        if self.max_spill_bytes is not None:
            spill = index(self.max_spill_bytes)
            if spill < 1:
                raise ValueError("max_spill_bytes must be positive")
            object.__setattr__(self, "max_spill_bytes", spill)
