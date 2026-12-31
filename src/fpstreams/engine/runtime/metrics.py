"""Mutable query-scoped counters with monotonic high-water marks."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True)
class QueryMetrics:
    """Runtime accounting that is reset for each independently compiled query."""

    live_tasks: int = 0
    high_water_tasks: int = 0
    open_files: int = 0
    high_water_open_files: int = 0
    spill_bytes: int = 0
    retained_spill_bytes: int = 0
    peak_retained_spill_bytes: int = 0
    memory_capacity_bytes: int = 0
    memory_ceiling_bytes: int = 0
    memory_headroom_bytes: int = 0
    memory_physical_available_bytes: int = 0
    memory_address_space_available_bytes: int = 0
    memory_process_rss_bytes: int = 0
    memory_environment_source: str = "unknown"
    memory_reserved_bytes: int = 0
    memory_peak_reserved_bytes: int = 0
    memory_reclaimable_bytes: int = 0
    memory_peak_reclaimable_bytes: int = 0
