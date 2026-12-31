"""Process-local working-memory coordination for query-owned operators."""

from __future__ import annotations

import os
import re
import struct
import sys
import threading
from collections.abc import Generator
from contextlib import contextmanager, suppress
from contextvars import ContextVar, Token
from dataclasses import dataclass
from pathlib import Path

from fpstreams.engine.runtime.limits import QueryLimits
from fpstreams.engine.runtime.metrics import QueryMetrics

_UNKNOWN_CAPACITY = 64 * 1024 * 1024
_SORT_RECORD_OVERHEAD = 96 + 5 * struct.calcsize("P")
_current_memory: ContextVar[QueryMemory | None] = ContextVar("fpstreams_query_memory", default=None)


def current_query_memory() -> QueryMemory | None:
    """Return the memory budget active for the current synchronous pipeline call."""
    return _current_memory.get()


@contextmanager
def query_memory_scope(memory: QueryMemory) -> Generator[None, None, None]:
    """Make one query's budget visible to its source and terminal while they execute."""
    token: Token[QueryMemory | None] = _current_memory.set(memory)
    try:
        yield
    finally:
        _current_memory.reset(token)


@dataclass(frozen=True, slots=True)
class MemoryCapacity:
    """Observed capacity at one execution boundary; unknown values stay explicit."""

    physical_available: int | None
    address_space_available: int | None
    process_data_available: int | None
    process_rss: int | None
    source: str

    @property
    def available(self) -> int | None:
        values = tuple(
            value
            for value in (
                self.physical_available,
                self.address_space_available,
                self.process_data_available,
            )
            if value is not None
        )
        return min(values) if values else None


def _read_int(path: Path) -> int | None:
    try:
        value = path.read_text().strip()
    except OSError:
        return None
    if value == "max":
        return None
    try:
        return int(value)
    except ValueError:
        return None


def _mount_path(value: str) -> str:
    return re.sub(r"\\([0-7]{3})", lambda match: chr(int(match[1], 8)), value)


def _cgroup_headroom() -> int | None:
    try:
        memberships = Path("/proc/self/cgroup").read_text().splitlines()
        mounts = Path("/proc/self/mountinfo").read_text().splitlines()
    except OSError:
        return None

    candidates: list[int] = []
    for membership in memberships:
        hierarchy, controllers, group = membership.split(":", 2)
        if hierarchy == "0" and not controllers:
            controller = "memory"
            version = 2
        elif "memory" in controllers.split(","):
            controller = "memory"
            version = 1
        else:
            continue
        for entry in mounts:
            fields = entry.split()
            separator = fields.index("-")
            filesystem = fields[separator + 1]
            source_options = fields[separator + 3].split(",")
            if version == 2 and filesystem != "cgroup2":
                continue
            if version == 1 and (filesystem != "cgroup" or controller not in source_options):
                continue
            mount_root = _mount_path(fields[3])
            mount_point = Path(_mount_path(fields[4]))
            group_path = Path(group)
            try:
                relative = group_path.relative_to(mount_root)
            except ValueError:
                continue
            leaf = mount_point / relative
            current_name, limit_name = (
                ("memory.current", "memory.max")
                if version == 2
                else ("memory.usage_in_bytes", "memory.limit_in_bytes")
            )
            current = leaf
            while True:
                used = _read_int(current / current_name)
                limit = _read_int(current / limit_name)
                if used is not None and limit is not None and (version == 2 or limit < (1 << 60)):
                    candidates.append(max(0, limit - used))
                if current == mount_point:
                    break
                current = current.parent
                if mount_point not in current.parents and current != mount_point:
                    break
            break
    return min(candidates) if candidates else None


def _linux_memory() -> tuple[int | None, int | None, int | None, int | None, str]:
    physical = None
    rss = None
    virtual = None
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemAvailable:"):
                physical = int(line.split()[1]) * 1024
                break
        pages = Path("/proc/self/statm").read_text().split()
        page_size = os.sysconf("SC_PAGE_SIZE")
        virtual = int(pages[0]) * page_size
        rss = int(pages[1]) * page_size
    except (OSError, ValueError, IndexError):
        pass
    data = None
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmData:"):
                data = int(line.split()[1]) * 1024
                break
    except (OSError, ValueError, IndexError):
        pass
    cgroup = _cgroup_headroom()
    source = "linux_memavailable_cgroup" if cgroup is not None else "linux_memavailable"
    if cgroup is not None:
        physical = cgroup if physical is None else min(physical, cgroup)
    return physical, rss, virtual, data, source


def _windows_memory() -> tuple[int | None, int | None, int | None, str]:
    import ctypes
    from ctypes import wintypes

    loader: type[ctypes.CDLL] = getattr(ctypes, "WinDLL", ctypes.CDLL)
    kernel32 = loader("kernel32", use_last_error=True)
    psapi = loader("psapi", use_last_error=True)

    class MemoryStatus(ctypes.Structure):
        _fields_ = [
            ("dwLength", wintypes.DWORD),
            ("dwMemoryLoad", wintypes.DWORD),
            ("ullTotalPhys", ctypes.c_ulonglong),
            ("ullAvailPhys", ctypes.c_ulonglong),
            ("ullTotalPageFile", ctypes.c_ulonglong),
            ("ullAvailPageFile", ctypes.c_ulonglong),
            ("ullTotalVirtual", ctypes.c_ulonglong),
            ("ullAvailVirtual", ctypes.c_ulonglong),
            ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
        ]

    status = MemoryStatus()
    status.dwLength = ctypes.sizeof(status)
    kernel32.GlobalMemoryStatusEx(ctypes.byref(status))

    class ProcessMemoryCounters(ctypes.Structure):
        _fields_ = [
            ("cb", wintypes.DWORD),
            ("PageFaultCount", wintypes.DWORD),
            ("PeakWorkingSetSize", ctypes.c_size_t),
            ("WorkingSetSize", ctypes.c_size_t),
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
            ("PagefileUsage", ctypes.c_size_t),
            ("PeakPagefileUsage", ctypes.c_size_t),
        ]

    counters = ProcessMemoryCounters()
    counters.cb = ctypes.sizeof(counters)
    psapi.GetProcessMemoryInfo(
        kernel32.GetCurrentProcess(),
        ctypes.byref(counters),
        counters.cb,
    )
    return (
        int(status.ullAvailPhys),
        int(status.ullAvailVirtual),
        int(counters.WorkingSetSize),
        "windows",
    )


def _discover_capacity() -> MemoryCapacity:
    physical = address_space = process_data = rss = None
    virtual = data = None
    source = "unknown"
    if sys.platform.startswith("linux"):
        physical, rss, virtual, data, source = _linux_memory()
    elif sys.platform == "win32":
        physical, address_space, rss, source = _windows_memory()
    elif sys.platform == "darwin":
        virtual = data = None
        with suppress(OSError, ValueError):
            physical = os.sysconf("SC_AVPHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
        source = "macos_sysconf_rlimit"
    if sys.platform != "win32":
        try:
            import resource

            for limit_name, current in (("RLIMIT_AS", virtual),):
                if current is None or not hasattr(resource, limit_name):
                    continue
                soft, _hard = resource.getrlimit(getattr(resource, limit_name))
                if soft >= 0 and soft != resource.RLIM_INFINITY:
                    remaining = max(0, soft - current)
                    address_space = (
                        remaining if address_space is None else min(address_space, remaining)
                    )
            if data is not None and hasattr(resource, "RLIMIT_DATA"):
                soft, _hard = resource.getrlimit(resource.RLIMIT_DATA)
                if soft >= 0 and soft != resource.RLIM_INFINITY:
                    process_data = max(0, soft - data)
        except (ImportError, OSError, ValueError):
            pass
    return MemoryCapacity(physical, address_space, process_data, rss, source)


class _MemoryPool:
    """Coordinate estimated engine reservations without owning operator objects."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.reserved = 0
        self.used = 0
        self.capacity = _UNKNOWN_CAPACITY // 2
        self.sampled = False

    def sample(
        self,
        observed: int | None,
        used_delta: int,
    ) -> int:
        with self.lock:
            self.used += used_delta
            safe_capacity = self.capacity if observed is None else max(0, observed + self.used) // 2
            if not self.sampled:
                self.capacity = safe_capacity
                self.sampled = True
            elif safe_capacity < self.capacity * 0.85:
                self.capacity = min(safe_capacity, self.capacity // 2)
            elif safe_capacity > self.capacity * 1.15:
                self.capacity = min(
                    safe_capacity,
                    self.capacity + max(1 << 20, self.capacity // 8),
                )
            return self.capacity

    def reserve(
        self,
        amount: int,
        user_ceiling: int | None,
        own: int,
        used_delta: int,
    ) -> bool:
        with self.lock:
            self.used += used_delta
            query_ceiling = max(0, self.capacity - (self.reserved - own))
            if user_ceiling is not None:
                query_ceiling = min(query_ceiling, user_ceiling)
            if amount > query_ceiling - own or self.reserved + amount > self.capacity:
                return False
            self.reserved += amount
            return True

    def return_reservation(self, amount: int) -> None:
        with self.lock:
            self.reserved -= amount

    def close_query(self, reserved: int, used_delta: int) -> None:
        with self.lock:
            self.reserved -= reserved
            self.used += used_delta

    def query_ceiling(self, own: int, user_ceiling: int | None) -> int:
        with self.lock:
            available = max(0, self.capacity - (self.reserved - own))
        return min(available, user_ceiling) if user_ceiling is not None else available


_POOL = _MemoryPool()


class QueryMemory:
    """Query-scoped estimated reservations over a shared process-local pool."""

    __slots__ = (
        "_budget",
        "_ceiling",
        "_metrics",
        "_reclaimable",
        "_reported_used",
        "_reserved",
        "_used",
    )

    def __init__(self, limits: QueryLimits, metrics: QueryMetrics) -> None:
        self._ceiling = limits.max_working_memory_bytes
        self._metrics = metrics
        self._budget = 0
        self._reserved = 0
        self._used = 0
        self._reported_used = 0
        self._reclaimable = 0
        self.refresh()

    def refresh(self) -> int:
        """Sample OS headroom at an operator boundary and return this query's ceiling."""
        capacity = _discover_capacity()
        _POOL.sample(
            capacity.available,
            self._used - self._reported_used,
        )
        self._reported_used = self._used
        ceiling = _POOL.query_ceiling(self._reserved, self._ceiling)
        self._budget = ceiling
        self._metrics.memory_capacity_bytes = (
            _UNKNOWN_CAPACITY if capacity.available is None else capacity.available
        )
        self._metrics.memory_ceiling_bytes = ceiling
        self._metrics.memory_headroom_bytes = max(0, ceiling - self._reserved)
        self._metrics.memory_physical_available_bytes = capacity.physical_available or 0
        self._metrics.memory_address_space_available_bytes = capacity.address_space_available or 0
        self._metrics.memory_process_rss_bytes = capacity.process_rss or 0
        self._metrics.memory_environment_source = capacity.source
        self._metrics.memory_reserved_bytes = self._reserved
        self._metrics.memory_reclaimable_bytes = self._reclaimable
        self._metrics.memory_peak_reclaimable_bytes = max(
            self._metrics.memory_peak_reclaimable_bytes, self._reclaimable
        )
        return ceiling

    @property
    def available_bytes(self) -> int:
        return max(0, self._budget - self._reserved)

    @property
    def budget_bytes(self) -> int:
        """Return the effective query ceiling from the last pressure sample."""
        return self._budget

    @property
    def reserved_bytes(self) -> int:
        """Return this query's outstanding operator reservations."""
        return self._reserved

    @property
    def used_bytes(self) -> int:
        return self._used

    def reserve(self, amount: int) -> bool:
        if not _POOL.reserve(
            amount,
            self._ceiling,
            self._reserved,
            self._used - self._reported_used,
        ):
            self._reported_used = self._used
            return False
        self._reported_used = self._used
        self._reserved += amount
        self._metrics.memory_reserved_bytes = self._reserved
        self._metrics.memory_peak_reserved_bytes = max(
            self._metrics.memory_peak_reserved_bytes, self._reserved
        )
        self._metrics.memory_reclaimable_bytes = self._reclaimable
        self._metrics.memory_peak_reclaimable_bytes = max(
            self._metrics.memory_peak_reclaimable_bytes, self._reclaimable
        )
        return True

    def account(self, amount: int, *, reclaimable: bool = False) -> None:
        self._used += amount
        if reclaimable:
            self._reclaimable += amount
        self._metrics.memory_headroom_bytes = max(0, self._budget - self._reserved)
        self._metrics.memory_reclaimable_bytes = self._reclaimable
        self._metrics.memory_peak_reclaimable_bytes = max(
            self._metrics.memory_peak_reclaimable_bytes, self._reclaimable
        )

    def release(self, amount: int, *, reclaimable: bool = False) -> None:
        self._used -= amount
        if reclaimable:
            self._reclaimable -= amount
        self._metrics.memory_headroom_bytes = max(0, self._budget - self._reserved)
        self._metrics.memory_reclaimable_bytes = self._reclaimable

    def return_reservation(self, amount: int) -> None:
        _POOL.return_reservation(amount)
        self._reserved -= amount
        self._metrics.memory_reserved_bytes = self._reserved
        self._metrics.memory_headroom_bytes = max(0, self._budget - self._reserved)

    def close(self) -> None:
        if self._reserved or self._used != self._reported_used:
            _POOL.close_query(self._reserved, self._used - self._reported_used)
            self._reserved = 0
            self._used = 0
            self._reported_used = 0
            self._reclaimable = 0
            self._metrics.memory_reserved_bytes = 0
            self._metrics.memory_reclaimable_bytes = 0
            self._metrics.memory_headroom_bytes = self._metrics.memory_ceiling_bytes


def estimate_sort_record(value: object, key: object) -> int:
    """Estimate retained value/key objects, row metadata, and Timsort workspace."""
    value_size = sys.getsizeof(value)
    key_size = 0 if key is value else sys.getsizeof(key)
    return value_size + key_size + _SORT_RECORD_OVERHEAD
