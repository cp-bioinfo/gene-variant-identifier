# GVI-303: Derive Per-Sample Zygosity from VCF FORMAT GT Instead of Record-Level INFO HOM

- **Status:** Done
- **Parent:** [GVI-300](./GVI-300%20-%20Algorithmic%20Correctness%20and%20Audit%20Hardening%20Epic.md)
- **Relates to:** `src/gvi/importers/vcf_importer/__init__.py`

## Motivation and expected outcome

`VcfImporter` derived `hh` (`Hom`/`Het`) solely from the record-level `INFO/HOM` flag and required `INFO/HOM` in the VCF header. On joint-called multi-sample VCFs, every sample on a record inherited the same `Hom`/`Het` label regardless of individual genotypes (including `0/0` hom-ref or `./.` no-call samples), and VCFs carrying standard `FORMAT/GT` without `INFO/HOM` were skipped.

Reading per-sample `FORMAT/GT` ensures accurate zygosity classification and emits rows only for samples carrying the current `ALT` allele, while falling back to `INFO/HOM` when `FORMAT/GT` is absent.

## Acceptance criteria

- [x] `VcfImporter` accepts VCFs defining either `FORMAT/GT` or `INFO/HOM` (skipping only if neither is present).
- [x] When `FORMAT/GT` is present on a sample, `alt_idx = i + 1` must appear in called alleles (skipping `0/0` hom-ref, different-alt carriers, and multi-sample `./.` no-calls); `hh` is `"Hom"` when all called alleles equal `alt_idx`, else `"Het"` (including `0/1` and compound-het `1/2`).
- [x] Single-sample `./.` no-calls fall back to `INFO/HOM` when present; VCFs without `FORMAT/GT` fall back to `INFO/HOM`.
- [x] Unit tests verify `1/1`, `0/1`, `0/0`, `./.`, `1/2`, and `FORMAT/GT`-only VCFs.

## Validation and delivery

- Covered by `tests/test_audit_bugfixes.py`.
- Land on local stacked branch `fix/audit-findings` referencing `GVI-303`.
