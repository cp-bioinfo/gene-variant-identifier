# GVI-400: Modernization Feedback and v0.3.0 Release Epic

- **Status:** In Progress
- **Branch:** `release/0.3.0`
- **Relates to:** [GVI-300](../correctness-epic/GVI-300%20-%20Algorithmic%20Correctness%20and%20Audit%20Hardening%20Epic.md), [notes.txt](./notes.txt)

## Motivation and expected outcome

Fold lab and researcher feedback from `planning/moderization-feedback-epic/notes.txt` into both the Python package and the local-first browser PWA, bring the TypeScript web engine to full parity with the seven audit correctness fixes (`GVI-301`–`GVI-307`), surface a `"Multiple Isoform Impacts"` (`Y`/`N`) flag across all outputs, standardize forward-genetics terminology (`Candidate Enriched Allele` and `Candidate Functional Sibling/Clone`), and prepare a clean `v0.3.0` release branch off `origin/main` without exposing local `paper_prep/` drafts.

## Scope

- [ ] [GVI-401](./GVI-401%20-%20Port%20Audit%20Correctness%20Fixes%20to%20Local-First%20Web%20Engine.md)
- [ ] [GVI-402](./GVI-402%20-%20Add%20Multiple%20Isoform%20Impacts%20Column%20Across%20All%20Outputs.md)
- [ ] [GVI-403](./GVI-403%20-%20Update%20Candidate%20Terminology%20Globally%20Across%20Code%20Outputs%20and%20Docs.md)
- [ ] [GVI-404](./GVI-404%20-%20Web%20UI%20Citation%20Footer%20and%20Genes%20of%20Interest%20UX%20Improvements.md)
- [ ] [GVI-405](./GVI-405%20-%20Release%200.3.0%20Version%20Alignment%20Changelog%20and%20Full%20Parity%20Validation.md)

## Validation and delivery

- Full Python checks: `uv run ruff check src tests && uv run mypy src && uv run pytest -m "not gui"`.
- Full Web/PWA checks: `cd web && npm run typecheck && npm test && npm run build`.
- Cell-for-cell golden parity between Python and TypeScript (`tests/test_golden_pipeline.py` and `web/src/engine/__tests__/goldenParity.test.ts`).
- `release/0.3.0` kept clean of `paper_prep/` files and ready for user-authorized merge/push.
