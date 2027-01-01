# GVI-304: Select Highest-Impact SnpEff EFF and ANN Annotation per Alt Allele

- **Status:** Done
- **Parent:** [GVI-300](./GVI-300%20-%20Algorithmic%20Correctness%20and%20Audit%20Hardening%20Epic.md)
- **Relates to:** `src/gvi/importers/vcf_importer/__init__.py`

## Motivation and expected outcome

`split_effects` in `VcfImporter` selected the first `ALT`-matching `EFF`/`ANN` entry (or `eff[0]`). When an alternate transcript or secondary entry carries a higher functional impact (for example, `HIGH` appearing after `MODIFIER`), the importer can shadow the most severe consequence on that allele.

Selecting the candidate annotation with highest severity (`HIGH` < `MODERATE` < `LOW` < `MODIFIER` < unknown) while preserving `ALT`-prefix filtering and first-seen tie breaking avoids isoform row explosion while prioritizing severe coding consequences.

## Acceptance criteria

- [x] `VcfImporter` dynamically resolves the impact column index from `eff_fields` matching normalized `c.effect_impact` or case-insensitive `"annotation_impact"`.
- [x] `split_effects` filters candidates by `f"{alt}|"` prefix when any entry matches the current `ALT` allele, otherwise evaluates all entries in `eff`.
- [x] Among candidates, `split_effects` selects the annotation with lowest rank in `{"HIGH": 0, "MODERATE": 1, "LOW": 2, "MODIFIER": 3}` (default `4`), preserving first-seen order on ties.
- [x] Unit tests verify `HIGH` is selected over an earlier `MODIFIER` entry for both `ANN` and legacy `EFF` records, while still honoring `ALT` matching.

## Validation and delivery

- Covered by `tests/test_audit_bugfixes.py`.
- Land on local stacked branch `fix/audit-findings` referencing `GVI-304`.
