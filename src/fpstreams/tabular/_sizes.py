"""Size validation shared by the tabular adapters."""

import operator


def positive_size(value: int, *, name: str = "batch_size") -> int:
    """Coerce an integer-like size and require it to be greater than zero."""
    try:
        size = operator.index(value)
    except TypeError:
        raise TypeError(f"{name} must be an integer") from None
    if size <= 0:
        raise ValueError(f"{name} must be positive")
    return size
