# GVI-405: Release 0.3.0 Version Alignment, Changelog, and Full Parity Validation

- **Status:** In Progress
- **Parent:** [GVI-400](./GVI-400%20-%20Modernization%20Feedback%20and%20v0.3.0%20Release%20Epic.md)
- **Depends on:** [GVI-401](./GVI-401%20-%20Port%20Audit%20Correctness%20Fixes%20to%20Local-First%20Web%20Engine.md), [GVI-402](./GVI-402%20-%20Add%20Multiple%20Isoform%20Impacts%20Column%20Across%20All%20Outputs.md), [GVI-403](./GVI-403%20-%20Update%20Candidate%20Terminology%20Globally%20Across%20Code%20Outputs%20and%20Docs.md), [GVI-404](./GVI-404%20-%20Web%20UI%20Citation%20Footer%20and%20Genes%20of%20Interest%20UX%20Improvements.md)

## Motivation and expected outcome

Align all package, web app, service worker, and packaging metadata to version `0.3.0`, document all correctness fixes and user-facing changes in `CHANGELOG.md`, update the local `paper-prep` draft sections to reflect implemented fixes, refresh the 9 private Google Drive evaluation workbooks, and verify every automated check passes before requesting merge/push authorization.

## Acceptance criteria

- Version updated to `0.3.0` across `pyproject.toml`, `src/gvi/__init__.py`, `web/package.json`, `web/public/sw.js`, `web/src/engine/vcfExporter.ts`, `packaging/bioconda/meta.yaml`, and `packaging/homebrew/gene-variant-identifier.rb`.
- `CHANGELOG.md` updated with a clear `0.3.0` entry covering `GVI-301`–`GVI-307` and `GVI-401`–`GVI-404`.
- All checks pass cleanly:
  - `uv run ruff check src tests`
  - `uv run mypy src`
  - `uv run pytest -m "not gui"`
  - `cd web && npm run typecheck && npm test && npm run build`
- `paper_prep/03_draft_sections.md` updated on the strictly local `paper-prep` branch (never pushed).
- Private Google Drive folder workbooks refreshed in-place with `v0.3.0` outputs (owner-only permissions preserved).

## Validation and delivery

- Branch `release/0.3.0` cleanly branched off `origin/main` with zero `paper_prep/` files, ready for user-authorized push.
