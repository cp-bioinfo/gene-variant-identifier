# GVI-300: Algorithmic Correctness and Audit Hardening Epic

- **Status:** Done
- **Branch:** `fix/audit-findings` (stacked locally on `paper-prep`)
- **Relates to:** [GVI-001](../modernization-epic/GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md), `paper_prep/01_code_audit.md`, `paper_prep/03_draft_sections.md`

## Motivation and expected outcome

During the Phase 1 algorithmic audit and Phase 3 literature review for the bioinformatics methods paper, seven correctness and edge-case bugs were identified in `src/gvi/`. Fixing these issues ensures allele-level accuracy, uncontaminated gene-level candidate counts, accurate per-sample zygosity from multi-sample VCFs, highest-impact effect selection, deterministic Excel conditional-format precedence, consistent three-valued NA filter semantics, and zero silent row drops during pool pivoting.

## Scope

- [x] [GVI-301](./GVI-301%20-%20Key%20Background%20and%20Positional%20Recurrence%20by%20Ref%20and%20Change%20Alleles.md)
- [x] [GVI-302](./GVI-302%20-%20Exclude%20Background%20Variants%20from%20Candidate%20Gene%20Counts%20and%20Homozygosity%20Ratios.md)
- [x] [GVI-303](./GVI-303%20-%20Derive%20Per-Sample%20Zygosity%20from%20VCF%20FORMAT%20GT%20Instead%20of%20Record-Level%20INFO%20HOM.md)
- [x] [GVI-304](./GVI-304%20-%20Select%20Highest-Impact%20SnpEff%20EFF%20and%20ANN%20Annotation%20per%20Alt%20Allele.md)
- [x] [GVI-305](./GVI-305%20-%20Enforce%20Highlight%20Precedence%20via%20stop_if_true%20in%20XlsxExporter.md)
- [x] [GVI-306](./GVI-306%20-%20Align%20BooleanFilterTree%20ne%20Operator%20with%20Three-Valued%20NA%20Semantics.md)
- [x] [GVI-307](./GVI-307%20-%20Preserve%20Rows%20with%20Missing%20Categorical%20Index%20Values%20in%20Pool%20Pivot%20Tables.md)

## Validation and delivery

- Dedicated regression tests in `tests/test_audit_bugfixes.py` covering all seven fixes.
- `uv run ruff check src tests && uv run mypy src && uv run pytest -m "not gui"`.
- Before/after comparison across historical multi-pool cohorts confirming exact behavioral impact (kept outside git).
