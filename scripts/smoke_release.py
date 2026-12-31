"""Exercise the release from a clean installation."""

from __future__ import annotations

import sys
from importlib.metadata import version

import fpstreams
from fpstreams import _native


def check_version(expected: str) -> None:
    versions = (version("fpstreams"), fpstreams.__version__, _native.version())
    if versions != (expected,) * 3:
        raise RuntimeError(
            f"expected {expected}; distribution={versions[0]}, "
            f"python={versions[1]}, native={versions[2]}"
        )


def main(expected: str) -> None:
    check_version(expected.removeprefix("v"))
    assert fpstreams.flow(range(4)).with_engine("native").map(fpstreams.item * 2).to_list() == [
        0,
        2,
        4,
        6,
    ]
    orders = fpstreams.rows([{"region": "eu", "amount": 10}, {"region": "eu", "amount": 20}])
    assert orders.group_by("region").aggregate(total=fpstreams.agg.sum("amount")).to_list() == [
        {"region": "eu", "total": 30}
    ]


if __name__ == "__main__":
    main(sys.argv[1])
