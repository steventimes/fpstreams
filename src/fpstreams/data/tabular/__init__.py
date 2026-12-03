"""Record-oriented pipelines and tabular interoperability."""

from fpstreams.data.tabular.external.spill_limits import SpillLimits
from fpstreams.data.tabular.factory import rows as _rows_factory
from fpstreams.data.tabular.grouped import GroupedRows
from fpstreams.data.tabular.rows import Rows

rows = _rows_factory

__all__ = ["GroupedRows", "Rows", "SpillLimits", "rows"]
