"""Check public consumer types and the expected rejection of invalid calls."""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CASES = ROOT / "tests" / "typing"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--python-version", default="3.11")
    version = parser.parse_args().python_version
    negative = (CASES / "invalid.py", CASES / "reduce_invalid.py")
    cases = (CASES / "valid.py", CASES / "reduce_examples.py", *negative)
    expected = {
        (path, line, marker[1])
        for path in negative
        for line, source in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
        if (marker := re.search(r"# error: ([\w-]+)\s*$", source))
    }
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "mypy",
            "--config-file=",
            "--no-site-packages",
            "--ignore-missing-imports",
            "--follow-imports=silent",
            "--no-incremental",
            "--cache-dir",
            os.devnull,
            "--show-error-codes",
            "--no-pretty",
            "--no-error-summary",
            "--python-version",
            version,
            *(str(path) for path in cases),
        ],
        cwd=ROOT,
        env={**os.environ, "MYPYPATH": str(ROOT / "src")},
        capture_output=True,
        text=True,
        timeout=120,
    )
    observed = {
        ((ROOT / match[1]).resolve(), int(match[2]), match[3])
        for line in result.stdout.splitlines()
        if (match := re.fullmatch(r"(.+?):(\d+):(?:\d+:)? error: .* \[([\w-]+)\]", line))
    }
    if result.returncode != 1 or not expected or observed != expected:
        print(result.stderr, end="", file=sys.stderr)
        print(result.stdout, end="", file=sys.stderr)
        print(f"Missing diagnostics: {sorted(expected - observed)}", file=sys.stderr)
        print(f"Unexpected diagnostics: {sorted(observed - expected)}", file=sys.stderr)
        return 1
    print(f"mypy Python {version}: consumer type contracts passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
