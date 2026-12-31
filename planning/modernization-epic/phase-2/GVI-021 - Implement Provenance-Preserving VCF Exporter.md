# GVI-021: Implement Provenance-Preserving VCF Exporter

- **Status:** Done
- **Phase:** Phase 2 (UX, VCF Export & Ecosystem)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-005](../bugs/GVI-005%20-%20Fix%20VcfImporter%20Schema%20Fallback%20and%20Annotation%20Handling%20Bugs.md), [GVI-013](../phase-1/GVI-013%20-%20Define%20Extensible%20Importer%20and%20Exporter%20Protocols%20and%20Harden%20Built-ins.md)
- **Relates to:** [GVI-015](../phase-1/GVI-015%20-%20Update%20Documentation,%20Provenance%20Logging,%20and%20Contributor%20Guides.md)

## Motivation and expected outcome

Bioinformatics workflows frequently chain downstream tools (`bcftools`, `SnpSift`, `IGV`, genome browsers) that consume valid VCF/BCF files. VCF headers traditionally carry forward full processing provenance—including source contigs, prior tool command lines, `INFO`/`FORMAT`/`FILTER` definitions, and new header records appended by each processing step—and Gene Variant Identifier should uphold that convention.

Because flattened DataFrames (especially from SnpEff TXT) discard raw VCF headers, contigs, and sample `FORMAT` fields, a faithful VCF exporter must build directly on the source VCF provenance captured by `VcfImporter` in `GVI-013`.

## Design constraints

- **Carry forward original VCF provenance:** Preserve source `##fileformat`, `##contig`, `##FILTER`, `##INFO`, `##FORMAT`, and upstream command-line header records (e.g., SnpEff, FreeBayes, bcftools) from the input VCFs rather than synthesizing stripped headers.
- **Append GVI provenance header lines:** Add structured VCF metadata lines recording tool name/version, UTC timestamp, CLI/API invocation or config hash, filter rule summary, and source pool/file mapping (following standard `bcftools`/`SnpEff` header conventions).
- **Define typed GVI `INFO` annotations:** Register explicit `##INFO` header lines for GVI-computed fields attached to output records (e.g., `GVI_POOL`, `GVI_BACKGROUND`, `GVI_CAND_POS`, `GVI_CAND_GENE`, `GVI_GENE_HOM_RATIO`, `GVI_FLAGGED`), and write valid VCF 4.2/4.3 records via `pysam.VariantFile` (supporting `.vcf`, `.vcf.gz` BGZF, and `.bcf`).
- **Source-record fidelity:** For VCF inputs, filter and annotate original source VCF records (preserving `QUAL`, `FILTER`, `INFO`, and per-sample `FORMAT`/`GT` data) rather than lossily reconstructing VCF rows from a melted table. Define explicit behavior when inputs are non-VCF (e.g., reject with a clear error explaining that VCF export requires VCF inputs, rather than silently fabricating broken VCF records).

## Acceptance criteria

- [x] `VcfExporter` implements the `ResultExporter` protocol (`GVI-013`) and is selectable via `--format vcf`, `vcf.gz`, and `bcf`.
- [x] Exported VCF files preserve upstream header lines, contigs, `INFO`/`FORMAT`/`FILTER` definitions, and original per-sample genotype fields, while adding typed `##INFO` definitions for GVI annotations (`GVI_POOL`, `GVI_BACKGROUND`, `GVI_CAND_POS`, `GVI_CAND_GENE`, `GVI_GENE_HOM_RATIO`, `GVI_FLAGGED`, `GVI_CATEGORY`) and a structured `##gene_variant_identifier=<...>` provenance header entry.
- [x] Exported `.vcf`, `.vcf.gz`, and `.bcf` files pass `pysam.VariantFile` round-trip validation.
- [x] Attempting VCF export on SnpEff TXT-only runs fails loudly with an actionable `ValueError`.
- [x] Unit and integration tests cover multi-pool genotype merging, multi-allelic records, BGZF-compressed `.vcf.gz` and `.bcf` output, provenance header inspection, CLI `--format`, and non-VCF input rejection.

## Validation and delivery

- Round-trip exported `.vcf` / `.vcf.gz` files through `pysam.VariantFile`, asserting preserved upstream headers, presence of GVI provenance headers, expected `INFO` values, and matching variant coordinates against the analysis DataFrame.
- Land as focused commit(s) referencing `GVI-021`.
