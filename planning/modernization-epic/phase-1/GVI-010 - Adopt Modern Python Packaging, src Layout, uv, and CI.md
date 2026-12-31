# GVI-010: Adopt Modern Python Packaging, `src/` Layout, `uv`, and CI

- **Status:** Ready
- **Phase:** Phase 1 (Core Modernization)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocks:** [GVI-011](GVI-011%20-%20Upgrade%20Core%20Runtime%20to%20Python%203.12-3.14,%20Pandas%202.3-3.0,%20and%20NumPy%202.md), [GVI-012](GVI-012%20-%20Harden%20Declarative%20Filter%20Engine%20with%20Typed%20Validation%20and%20Diagnostics.md), [GVI-013](GVI-013%20-%20Define%20Extensible%20Importer%20and%20Exporter%20Protocols%20and%20Harden%20Built-ins.md), [GVI-014](GVI-014%20-%20Build%20Modern%20CLI%20with%20Full%20Legacy%20YAML%20Compatibility.md), [GVI-015](GVI-015%20-%20Update%20Documentation,%20Provenance%20Logging,%20and%20Contributor%20Guides.md)
- **Relates to:** [GVI-002](../phase-0/GVI-002%20-%20Capture%20Golden%20Baseline%20on%20Legacy%20Python%203.6%20Oracle.md), [GVI-023](../phase-2/GVI-023%20-%20Distribution%20Packaging%20and%20Standard%20Seq-Tools%20Pipeline%20Comparison.md)

## Motivation and expected outcome

The repository currently relies on a Python 3.6 `Makefile` (`venv`, `requirements.txt`, `requirements.frozen.txt`), a hardcoded shebang (`#!/usr/bin/env ./venv/bin/python`), an unbundled `lib/` folder, and no automated linting, type checking, or CI.

Migrating to a PEP 621 `pyproject.toml`, `src/` layout, `uv` lockfile, strict pytest configuration, `ruff`, static typing, and GitHub Actions creates a reproducible foundation aligned with SPEC 0 and the repository's validation rules.

## Packaging structure note

Default recommendation: start with a **single `src/`-layout package** with optional extras (`gui`, `xls`) and strict internal module boundaries—specifically keeping the declarative filter engine free of any genomics/GVI imports so it can be extracted into a `uv` workspace member or standalone PyPI package later with minimal friction if standalone demand materializes. (If a `uv` workspace monorepo is chosen upfront instead, update the package boundary section below before implementation.)

## Acceptance criteria

- [ ] PEP 621 `pyproject.toml` with `requires-python = ">=3.12"` (SPEC 0 compatible), clean runtime dependencies (pruning unused `six`, `pytz`, `matplotlib`, `memory-profiler`, `psutil`, `pyparsing`, `cycler`, `kiwisolver`, `jdcal`, and replacing `contexttimer`), optional extras (`gui`, `xls`), and `dependency-groups` (`test`, `lint`, `dev`).
- [ ] `uv.lock` committed and validated with `uv lock --check`.
- [ ] `src/gene_variant_identifier/` package layout with a backward-compatible import shim (if needed for legacy `from lib import GeneVariantIdentifier` scripts) and `gene_variant_identifier.py` preserved as a thin compatibility wrapper.
- [ ] Strict tool configuration in `pyproject.toml`:
  - `pytest` with `addopts = "--strict-markers --strict-config -ra"`, `xfail_strict = true`, registered markers (`unit`, `integration`, `oracle`), `pytest-timeout`, and branch coverage covering unimported source modules.
  - `ruff` (lint + format) and `mypy` (or `pyright`) configured for read-only check commands.
- [ ] `Makefile` updated with read-only check targets (`lint-check`, `type-check`, `test`, `wheel-test`) distinct from mutating targets (`format`, `lock`).
- [ ] GitHub Actions workflow running `ruff`, type checks, `uv lock --check`, pytest across Python 3.12, 3.13, and 3.14, and built-wheel verification.
- [ ] `AGENTS.md` navigation table updated to reflect the new `src/` and `pyproject.toml` layout.

## Validation and delivery

- `uv lock --check`, `ruff check .`, `ruff format --check .`, type checker, and `uv run --no-sync pytest` all pass on Python 3.12–3.14.
- Wheel build (`uv build`) + installed-wheel test (`uv pip install --no-deps dist/*.whl` + `pytest -o pythonpath=`) passes.
- Land as focused commit(s) referencing `GVI-010`.

## Anti-Goals

- Do not alter runtime analysis logic or fix behavioral bugs in this ticket; keep structural packaging separate from `GVI-011` and `GVI-003`–`GVI-008`.
