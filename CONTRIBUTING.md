# Contributing to fpstreams

Thank you for taking the time to improve fpstreams. Small, focused changes are
easier to review and safer to release than broad rewrites.

## Set up the repository

Python 3.11 or newer, Rust, and [uv](https://docs.astral.sh/uv/) are required for
the complete development environment.
Use a complete Python installation with the standard-library `_ctypes` and
`_contextvars` modules. Native Rust tests embed this interpreter.

```bash
uv sync --locked --no-default-groups --group test --group lint --group type --extra sketch
```

The sketch extra needs Apache DataSketches. Its 5.2.0 release has no CPython
3.14 or 3.15 wheel. Source builds need CMake 3.16 or newer, a C++17 compiler,
and access to the upstream DataSketches C++ repository. Python 3.11–3.13 can
use prebuilt wheels. The base library and other checks remain available without this extra.

## Make a change

- Preserve ordering, object identity, errors, source ownership, and cleanup when
  adding an optimized path. Unsupported shapes must retain the canonical fallback.
- Keep modules organized by one clear responsibility. Prefer an existing domain
  package over adding another top-level facade or one-file helper.
- Add regression tests to the closest existing test module. Avoid creating a
  new test file for a single case.
- Write public docstrings with Google sections and Markdown references. Indent
  continuation lines within a `Returns:` item by four extra spaces; name tuple
  elements when describing them separately. Check the rendered tables after editing.
- Preserve behavior across input sizes, types, and cardinalities.

## Internal execution code

`data/tabular/rows.py` retains public validation and live materialization hooks.
`engine/planning/model/logical.py` assembles validated binary join plans for both join modes.

`engine/planning/compilation/compiler.py` owns unary-stage compilation and source-free plan caches.
`engine/planning/backends/relational/__init__.py` builds relation trees using that same stage compiler;
`engine/planning/backends/relational/specs.py` recognizes backend candidates without opening inputs.

`engine/execution/relational/` keeps dispatch and live source/selector proofs at its
package entry point. `native_group.py` owns optional native grouping ABIs, and
`collector_group.py` owns first-seen Collector state and cleanup. Its hash lookup
must observe replacements made by key and Collector callbacks.

`core/streams/flow_terminals.py` keeps public methods and canonical identity guards.
Its helpers in `core/streams/_terminals/` accept the live terminal owner through
explicit protocols. `reductions.py` groups numeric and frequency reductions;
`structural.py` and `unique.py` retain their separate optimization guards.
Keep a binding live when callbacks can replace it;
copying that binding into a helper module can silently bypass the replacement.
Add regression tests to the existing contract, engine, and flow modules.

`engine/execution/arrow/__init__.py` owns batch dispatch, safety proofs, and the live bindings
used by optimized paths. `numeric.py` implements exact column reductions
and borrowed-buffer means; `sort.py` implements retained-column sorting.
Their hooks read the owner module at each boundary. Keep source claims,
conversion callbacks, fallback, and buffer release in the same order when
moving execution code.

`engine/execution/asynchronous/` owns the async physical executor: its package entry
point composes nodes, `operators.py` contains serial iterators and dispatch,
`concurrent.py` owns map/prefetch queues, and `merge.py` and `timers.py` manage
nested sources and timed work. `engine/execution/pairs/` groups key/value execution.

`engine/planning/backends/arrow/` keeps prefix planning at its package entry point and source
adaptation in `source.py`. `engine/planning/backends/pairs/` owns pair-stage recognition and
its guarded integer-expression implementation in `i64_expression.py`.

`engine/planning/model/semantics/` keeps stable fact types at its package entry point and
rules with their analyzer in `analysis.py`. `data/tabular/io/` groups output methods,
text sources, and database sources/sinks. Internal module paths may change;
use the documented `fpstreams` imports for application code.

## Run the checks

CI runs the Python suite, Rust tests, lint, and mypy on Linux with Python 3.12.
Select the free-threaded option when starting CI manually to also check native
import and concurrent execution on Python 3.14t.

Run the test module closest to your change:

```bash
uv run --no-sync pytest -q tests/streams/test_flow.py
```

Use the following checks for changes to types, Rust, or the documentation site:

```bash
uv run --no-sync python scripts/check_typing.py
uv run --no-sync cargo test --locked --manifest-path rust/Cargo.toml
uv sync --locked --only-group docs
uv run --no-sync python scripts/build_browser_wheel.py
uv run --no-sync mkdocs build --strict -f fpstreams/mkdocs.yml
```

The type check runs mypy against the positive and negative consumer fixtures in
`tests/typing/`, targeting Python 3.11 by default. Use `--python-version` to
select another target. The negative fixtures mark expected diagnostics and are
static inputs. The [Flow reduce guide](fpstreams/docs/reference/flow.md)
explains the current typing and links to the runnable examples.

Release builds reuse CI, then install and smoke-test each wheel and the source
distribution in a clean environment. The smoke check exercises both execution
engines, verifies installed file hashes, and checks missing optional dependencies.
Documentation deployment builds the site and browser wheel on relevant changes
to `master`.

## Open a pull request

Describe the user-visible problem, the chosen boundary, and how you verified the
change. Keep local build artifacts out of the
commit. By participating, you agree to communicate respectfully and focus review
comments on the work.
