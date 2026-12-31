# GVI-005: Fix VcfImporter Schema Fallback and Annotation Handling Bugs

- **Status:** Backlog
- **Phase:** Bugs (target: Phase 1)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-002](../phase-0/GVI-002%20-%20Capture%20Golden%20Baseline%20on%20Legacy%20Python%203.6%20Oracle.md)
- **Relates to:** [GVI-013](../phase-1/GVI-013%20-%20Define%20Extensible%20Importer%20and%20Exporter%20Protocols%20and%20Harden%20Built-ins.md), [GVI-021](../phase-2/GVI-021%20-%20Implement%20Provenance-Preserving%20VCF%20Exporter.md)

## Motivation and expected outcome

Inspecting `lib/importers/vcf_importer/__init__.py` surfaces three bugs that silently corrupt or drop VCF data:

1. **All-or-nothing schema/dtype fallback (lines 140–157):** When even one parsed `EFF`/`ANN` subfield name is not listed in `columns.LOOKUP`, `len(columns) != len(raw_columns)` evaluates true and the importer skips **all** column normalization, `astype(dtype)`, and `fillna(defaults)` — leaving recognized columns with wrong dtypes and raw names.
2. **Gene-ID regex mismatch with `FlaggedGenesImporter` (line 13):** `VcfImporter` uses `^AT[1-5]G\d{5}$`, missing mitochondrial/chloroplast genes (`M`/`C`) and isoform suffixes (`\.\d+`) that `FlaggedGenesImporter` accepts (`^AT(?:[1-5]|M|C)G[0-9]{5}(?:\.[0-9]+)?$`).
3. **Annotation handling edge cases (lines 98–104, 121–138):** `split_effects` only inspects `eff[0]` (ignoring additional annotations on multi-allelic or multi-transcript records) and silently assumes `rec.info.get(type_info_key)` has at least `len(rec.alts)` entries and `rec.alts` is non-None.

## Acceptance criteria

- [ ] Recognized VCF / SnpEff `EFF`/`ANN` columns are always normalized, typed, and filled individually regardless of whether unrecognized extra annotation subfields are present in the header.
- [ ] Gene-ID matching uses a single shared default pattern consistent across `VcfImporter` and `FlaggedGenesImporter` (and ready to be made configurable in `GVI-013`).
- [ ] Defensive handling for missing `rec.alts`, missing/short `TYPE`/`VARTYPE` tuples, and multi-allelic `ANN`/`EFF` entries is implemented and documented; behavior for primary vs multi-annotation selection is explicitly tested so published-baseline expectations remain clear.
- [ ] Synthetic VCF unit tests (including surgical corruption cases per the testing charter) prove each bug fix fails against the old implementation and passes after the fix.

## Validation and delivery

- Targeted `VcfImporter` unit tests covering `EFF`, `ANN`, extra unrecognized subfields, `ATM`/`ATC` gene IDs, multi-allelic records, and malformed headers.
- Land as a standalone commit referencing `GVI-005`.
