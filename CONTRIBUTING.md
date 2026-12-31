# Contributing to fpstreams

Small, focused changes are easier to review than broad rewrites. Check current
callers and contracts before changing an execution path.

## Set up the repository

Python 3.11 or newer, Rust, and [uv](https://docs.astral.sh/uv/) are required
for the complete development environment. Use a complete Python installation
with `_ctypes` and `_contextvars`; Rust tests embed this interpreter.

```bash
uv sync --locked --no-default-groups --extra test --group lint --group type
```

The optional sketch extra uses Apache DataSketches. Its native source build
requires CMake 3.16 or newer, a C++17 compiler, and access to the upstream
DataSketches C++ repository.

## Make a change

- Preserve ordering, object identity, errors, source ownership, and cleanup when
  adding an optimized path.
- Keep modules in the existing domain packages. Add a module only when it owns
  a distinct responsibility used by production code.
- Add a regression test to the closest existing test module when a changed
  user-visible contract lacks coverage.
- Keep native wrappers, stubs, PyO3 exports, and callers in sync.
- Update maintained documentation when public behavior changes.

The main source areas are `core` for public flows, expressions, and collectors;
`data` for adapters and tabular I/O; `engine/planning` for logical and physical
planning; `engine/execution` for backend kernels; and `engine/runtime` for query
ownership, limits, and reporting. These paths describe current boundaries, not
an API for application imports.

## Documentation style

Write from current source contracts and runnable public APIs. Keep one
substantial explanation in one authoritative page, and link to it elsewhere.
Use plain, precise English and consistent terms for backends, execution
strategies, working memory, spill, and materialization. Aim for 14–20 words per
sentence on average; treat 25 words as a practical soft ceiling. Vary sentence
length naturally and preserve technical qualifications. Review substantial
prose with the available humanizer guidance. Support performance claims with
measurements and state the workload; do not infer speed or memory guarantees
from an implementation detail. Update examples when their public contracts
change.

## Run checks

CI runs Python tests, Rust tests, lint, and mypy. Run complexity checks locally
with `ruff check --extend-select C901 src` when reviewing complex code. Run the narrowest relevant
checks while developing, then the required CI checks for the change.

```bash
uv run --no-sync pytest -q tests/streams/test_flow.py
uv run --no-sync python scripts/check_typing.py
uv run --no-sync cargo test --locked --manifest-path rust/Cargo.toml
uv run --no-sync mkdocs build --strict -f fpstreams/mkdocs.yml
```

The type check includes positive and negative consumer fixtures in
`tests/typing/`. Documentation deployment also builds the browser wheel. Release
builds use CI and smoke-test installed wheels and the source distribution.

Free-threaded Python is experimental. To check it locally with CPython 3.14t,
install the locked core test group and confirm that native import leaves the GIL
disabled before running the concurrency tests:

```bash
uv sync --locked --python 3.14t --no-default-groups --group test-core
uv run --no-sync python -c 'import sys; import fpstreams._native; assert not sys._is_gil_enabled()'
uv run --no-sync pytest -q tests/execution/test_runtime.py::test_free_threaded_flow_smoke
```

## Open a pull request

Describe the user-visible problem, the chosen boundary, and how you verified
the change. Keep local build artifacts out of the commit. Report unavailable
checks and remaining failures plainly.
