"""Query-owned spill paths that never remove caller-owned parent directories."""

from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

from fpstreams.engine.runtime.metrics import QueryMetrics
from fpstreams.engine.runtime.ownership.resources import ResourceRegistry


class SpillFileRegistry:
    """Create temporary query directories and validate registered child paths."""

    def __init__(self, resources: ResourceRegistry, metrics: QueryMetrics) -> None:
        self._resources = resources
        self._metrics = metrics
        self._directories: list[Path] = []
        self._files: dict[Path, int] = {}
        self._limit: int | None = None
        self._pending = 0

    def set_limit(self, limit: int | None) -> None:
        """Set this query's retained temporary-space ceiling."""
        self._limit = limit

    def create_directory(self, parent: str | Path | None = None) -> Path:
        """Create and own a fresh spill directory below an optional caller parent."""
        if self._resources.closed:
            raise RuntimeError("query resource registry is closed")
        directory = Path(tempfile.mkdtemp(prefix="fpstreams-", dir=parent))
        try:
            self._resources.own(directory, self._remove_directory)
        except BaseException:
            # The registry may close between the preflight check and registration.
            shutil.rmtree(directory, ignore_errors=True)
            raise
        self._directories.append(directory)
        return directory

    def register(self, path: str | Path) -> Path:
        """Validate that a spill file is below a directory this query created."""
        candidate = Path(path)
        resolved = candidate.resolve(strict=False)
        if not any(resolved.is_relative_to(directory.resolve()) for directory in self._directories):
            raise ValueError("spill path must be below a query-owned spill directory")
        self._files.setdefault(candidate, candidate.stat().st_size if candidate.exists() else 0)
        return candidate

    def available_growth_bytes(self) -> int | None:
        if self._limit is None:
            return None
        return self._limit - self._metrics.retained_spill_bytes - self._pending

    def check_write(self, path: str | Path, size: int) -> None:
        """Reject a known framed write before it grows a query-owned run."""
        if self._limit is None:
            return
        retained = self._metrics.retained_spill_bytes + self._pending
        if retained + size > self._limit:
            from fpstreams.errors import BufferLimitError

            raise BufferLimitError(
                f"temporary spill space would exceed max_spill_bytes={self._limit}: "
                f"retained={retained}, next_write={size}"
            )

    def reserve_growth(self, size: int) -> None:
        """Hold temporary-space headroom for an uncommitted SQLite page growth."""
        self.check_write("", size)
        self._pending += size

    def settle_growth(self, path: str | Path, reserved: int) -> None:
        """Replace a conservative SQLite growth estimate with its committed file size."""
        self._pending -= reserved
        self.sync_file_size(path)

    def release_growth(self, reserved: int) -> None:
        """Return an uncommitted temporary-space estimate on database close."""
        self._pending -= reserved

    def record_write(self, size: int, path: str | Path) -> None:
        """Record bytes written by an opted-in spill implementation."""
        if type(size) is not int or size < 0:
            raise TypeError("spill write size must be a non-negative int")
        self._metrics.spill_bytes += size
        file_path = Path(path)
        self._files[file_path] = self._files.get(file_path, 0) + size
        self._metrics.retained_spill_bytes += size
        self._metrics.peak_retained_spill_bytes = max(
            self._metrics.peak_retained_spill_bytes,
            self._metrics.retained_spill_bytes,
        )

    def sync_file_size(self, path: str | Path) -> int:
        """Reconcile SQLite page growth with retained temporary-space accounting."""
        file_path = Path(path)
        size = file_path.stat().st_size
        previous = self._files.get(file_path, 0)
        delta = size - previous
        if delta > 0:
            self.check_write(file_path, delta)
        self._files[file_path] = size
        self._metrics.retained_spill_bytes += delta
        self._metrics.peak_retained_spill_bytes = max(
            self._metrics.peak_retained_spill_bytes,
            self._metrics.retained_spill_bytes,
        )
        return size

    def delete(self, path: str | Path) -> None:
        """Delete one registered temporary file and return its retained capacity."""
        file_path = Path(path)
        file_path.unlink(missing_ok=True)
        self._metrics.retained_spill_bytes -= self._files.pop(file_path, 0)

    def _remove_directory(self, directory: Path) -> None:
        """Remove one owned directory and all retained-file accounting below it."""
        shutil.rmtree(directory, ignore_errors=True)
        prefix = directory.resolve()
        for path, size in tuple(self._files.items()):
            if path.resolve().is_relative_to(prefix):
                self._metrics.retained_spill_bytes -= size
                del self._files[path]
