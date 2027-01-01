# GVI-402: Add Multiple Isoform Impacts Column Across All Outputs

- **Status:** In Progress
- **Parent:** [GVI-400](./GVI-400%20-%20Modernization%20Feedback%20and%20v0.3.0%20Release%20Epic.md)
- **Relates to:** [GVI-304](../correctness-epic/GVI-304%20-%20Select%20Highest-Impact%20SnpEff%20EFF%20and%20ANN%20Annotation%20per%20Alt%20Allele.md), [notes.txt](./notes.txt)

## Motivation and expected outcome

After `GVI-304` selects the single highest-impact SnpEff annotation per allele, downstream spreadsheets still show only one consequence row per variant/sample. Adding an explicit `"Multiple Isoform Impacts"` (`Y`/`N`) column to all outputs alerts researchers when a variant affects multiple isoforms with differing functional consequences or severity tiers.

## Acceptance criteria

- Canonical column `multi_isoform_impacts` (`"Multiple Isoform Impacts"`, default `"N"`) added to `src/gvi/columns.py` and `web/src/engine/columns.ts`.
- `VcfImporter` (Python) and `parseVcfText` (TypeScript) set `"Y"` when an `ALT` allele has `> 1` distinct `(effect_impact, effect)` across its `EFF`/`ANN` entries, and `"N"` otherwise.
- `SnpEffImporter` (Python) and `parseSnpEffText` (TypeScript) set `"Y"` when the same `(chromo, pos, ref, change)` appears in multiple rows with `> 1` distinct `(effect_impact, effect)` (or distinct `effect` if `effect_impact` is absent) in that file, and `"N"` otherwise.
- `multi_isoform_impacts` is retained automatically in output tables even when custom `Select Columns` lists omit it, so every Excel, CSV, and Web UI output displays it.
- `VcfExporter` (Python) and `exportAnalysisToVcf` (TypeScript) emit `##INFO=<ID=GVI_MULTI_ISOFORM_IMPACT,Number=1,Type=String,Description="Whether multiple distinct isoform impacts exist for this allele (Y/N)">` with values `Y` or `N`.
- Unit tests in Python and TypeScript cover single-isoform (`N`), multi-isoform same-consequence (`N`), multi-isoform differing-impact (`Y`), SnpEff TXT, and VCF export.

## Validation and delivery

- `uv run pytest tests/test_audit_bugfixes.py tests/test_vcf_exporter.py` and `cd web && npm test`.
