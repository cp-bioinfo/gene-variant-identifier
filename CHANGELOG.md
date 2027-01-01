# Changelog

All notable changes to Gene Variant Identifier are recorded here.

## 0.3.0 — 2026-12-31

### Algorithmic Correctness & Audit Hardening (`GVI-300`–`GVI-307`, `GVI-401`)
Implemented identically across both the Python package (`src/gvi/`) and the local-first TypeScript browser PWA (`web/src/engine/`):
- **Allele-Specific Background & Sibling/Clone Keying (`GVI-301`):** `background` and `cand_pos` now match on canonical `(ref, alt)` alleles in addition to `(chromo, pos)`, resolving IUPAC heterozygous SNV codes (e.g., `G→R` ⇒ `A`, `C→Y` ⇒ `T`) so distinct mutant alleles at the same site are preserved while heterozygous/homozygous calls of the same background SNP still match.
- **Uncontaminated Enriched-Allele Counts & Homozygosity (`GVI-302`):** Excluded `background > 0` rows before computing `cand_gene` and `cand_gene_hom_ratio`, setting `cand_gene = 0` on background rows so parental polymorphisms cannot inflate single-sample hits or skew gene homozygosity percentages.
- **Per-Sample VCF `FORMAT/GT` Zygosity (`GVI-303`):** Derived `Hom`/`Het` from per-sample `FORMAT/GT` (skipping `0/0`, non-carriers on multi-allelic sites, and uncalled multi-sample `./.`, with `INFO/HOM` fallback for single-sample GT-less VCFs).
- **Highest-Impact SnpEff Annotation Selection (`GVI-304`):** Selected the most severe `ALT`-matching `EFF`/`ANN` transcript annotation (`HIGH > MODERATE > LOW > MODIFIER`) rather than blindly taking the first listed entry.
- **Deterministic Excel Highlight Precedence (`GVI-305`):** Enforced `stop_if_true=True` in Python `XlsxExporter` and mutually exclusive priority formulas in ExcelJS so **Background (gray) > Candidate Functional Sibling/Clone (yellow) > Candidate Enriched Allele (green)** renders consistently across spreadsheet apps.
- **Three-Valued NA Semantics for `ne` (`GVI-306`):** Missing/NA cells no longer pass `ne` filter predicates in `BooleanFilterTree`.
- **NA-Preserving Pool Pivots (`GVI-307`):** Preserved variants with missing categorical or float index values in per-pool pivot tables (`dropna=False`).

### Researcher Feedback & UX Improvements (`GVI-400`–`GVI-405`)
- **Multiple Isoform Impacts Flag (`GVI-402`):** Added `"Multiple Isoform Impacts"` (`Y`/`N`, key `multi_isoform_impacts`) automatically across all Excel, CSV, and Web UI outputs, plus `GVI_MULTI_ISOFORM_IMPACT` (`Y`/`N`) in exported VCF/BGZF/BCF files.
- **Forward-Genetics Terminology (`GVI-403`):** Renamed `"Candidate: Gene"` → **`Candidate Enriched Allele`** and `"Candidate: Positional"` → **`Candidate Functional Sibling/Clone`** (Excel tab: `Cand. Functional Sibling_Clone`, 30 chars) across outputs, UI, VCF categories, and docs while keeping internal column keys (`cand_gene`, `cand_pos`) backward-compatible.
- **Web UI Citation Footer & Genes of Interest UX (`GVI-404`):** Added a persistent release-version-specific citation footer with one-click Copy Citation and Copy BibTeX buttons on every page, simplified the Genes of Interest list-name placeholder to `"List name"`, expanded organism presets to cover mouse (`ENSMUSG`, `MGI`), *Drosophila*, *C. elegans*, yeast, and zebrafish, and clarified the organism pattern InfoTip for unlisted species.

## 0.2.0 — 2026-12-30

### Phase 2 — VCF Export, Filter Extensions, GUI & Distribution
- **Provenance-Preserving VCF/BCF Exporter (`GVI-021`):** Added `gvi.exporters.VcfExporter` (`--format vcf|vcf.gz|bcf`) carrying forward full upstream VCF headers, contigs, `INFO`/`FORMAT`/`FILTER` definitions, and per-sample genotypes while merging cross-pool calls and appending typed `GVI_*` `INFO` tags plus `##gene_variant_identifier=<...>` provenance metadata.
- **Safe `expr:` Rules & Opt-In Accessor (`GVI-022`):** Added AST-whitelisted pandas query `expr:` rules to `BooleanFilterTree` and an opt-in `df.gvi_filter` DataFrame accessor (`gvi.filters.accessor`).
- **Decoupled GUI App (`GVI-020`):** Added toolkit-independent `gvi.gui.controller` and optional `PySide6` desktop window (`gvi-gui`, behind the `gui` extra) with live YAML validation, background `QThread` progress/cancellation, and interactive summary table.
- **Distribution (`GVI-023`):** Added multi-stage `Dockerfile`, PyPI package metadata, and Bioconda recipe draft (`packaging/bioconda/meta.yaml`).

### Phase 1 — Core Modernization & Architecture
- **Packaging & CI (`GVI-010`):** Migrated to `src/gvi/` package layout with PEP 621 `pyproject.toml`, `uv.lock`, `ruff`, `mypy`, `pytest` + branch coverage, built-wheel verification, and GitHub Actions CI across Python 3.12–3.14. Preserved `lib/__init__.py` compatibility shim and root `gene_variant_identifier.py`.
- **Golden Baseline (`GVI-002`):** Added synthetic multi-pool SnpEff TXT, SnpEff VCF (`EFF` and `ANN`), flagged-genes workbook fixtures, and deterministic golden baselines captured from the unmodified Python 3.6.15 / pandas 0.23.4 oracle.
- **Runtime Upgrade (`GVI-011`):** Upgraded runtime support to Python 3.12–3.14, pandas 2.3–3.1+, NumPy 2.x, `pysam` 0.24+, `openpyxl` 3.1+, `xlsxwriter` 3.2+, `PyYAML` 6.x, and `natsort` 8.x. Removed unmaintained `contexttimer` and unused legacy dependencies; replaced `print(...)` with stdlib `logging`.
- **Declarative Filter Engine (`GVI-012`):** Rebuilt `gvi.filters.BooleanFilterTree` as a domain-free, Pydantic v2-validated filter engine with missing-value safety, `from_yaml`, and per-rule attrition audit counts (`apply_with_audit`).
- **Extensible Protocols & VCF Provenance (`GVI-013`):** Added `VariantImporter` and `ResultExporter` protocols, `importlib.metadata.entry_points` discovery (`gvi.importers`, `gvi.exporters`), pure in-memory analysis (`gvi.analysis`), configurable gene-ID regex & `hom_value`, and `VcfSourceProvenance` header capture.
- **Modern CLI (`GVI-014`):** Added Typer-based `gvi` and `gene-variant-identifier` CLI commands supporting standalone filter YAMLs, `--columns`/`--columns-file`, `--flagged-genes`, `--output`, `--format`, and full backward compatibility with legacy `gene_variant_identifier.yaml`.

### Explicit Bug Fixes (Behavioral Changes vs. Legacy Python 3.6 Version)
- **`GVI-003` (`BooleanFilterTree`):** Fixed De Morgan negation bug where `exclude: {or: [...]}` and `exclude: {and: [...]}` previously failed to invert compound child rules, and implemented the previously unimplemented `not` operator. *Note:* Legacy configs relying on a buggy compound `exclude` block will now exclude matching rows accurately.
- **`GVI-004` (`XlsxExporter`):** Fixed autofilter off-by-one that omitted the last data row (`af_row - 1` → `af_row`), fixed the trailing column-width loop that overwrote the `0%` number format on `Gene Hit Homozygosity`, added Excel 31-character sheet-name truncation/deduplication, and guarded missing highlight columns.
- **`GVI-005` (`VcfImporter`):** Fixed all-or-nothing schema fallback where a single unrecognized `EFF`/`ANN` subfield skipped normalization and typing for every column; unified gene-ID regex with `FlaggedGenesImporter` (`AT[1-5|M|C]G\d{5}`); added defensive handling for missing `ALT`, short `TYPE`/`VARTYPE`, and allele-matched multi-allelic `ANN` annotations.
- **`GVI-006` (`columns.py` / `VcfImporter`):** Replaced `uint64` + `-1` sentinel (which raises `OverflowError` under NumPy 2.0 NEP 50) with signed `int64` (`UINT64` kept as compatibility alias) and filled missing integers before casting.
- **`GVI-007` (`GeneVariantIdentifier`):** Fixed `add_candidate_gene_hh_ratios` to handle unobserved `hh` categories and non-categorical string dtypes safely under pandas 3.0+, and replaced `flagged_gene > 0` with explicit boolean filtering.
- **`GVI-008` (Resource leaks & Python 3.12+ warnings):** Closed file handles cleanly in `ConfigImporter` and `VcfImporter` early-return paths, and converted regex string literals to raw strings.
