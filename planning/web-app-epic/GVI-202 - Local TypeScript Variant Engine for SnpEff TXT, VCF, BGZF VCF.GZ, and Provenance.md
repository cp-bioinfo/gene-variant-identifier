# GVI-202: Local TypeScript Variant Engine for SnpEff TXT, VCF, BGZF VCF.GZ, and Provenance

- **Status:** Ready
- **Parent:** [GVI-200 - Public-Internet-Safe Local-First Web App Epic](GVI-200%20-%20Public-Internet-Safe%20Local-First%20Web%20App%20Epic.md)
- **Blocks:** [GVI-204](GVI-204%20-%20Multi-Pool%20Analysis%20Engine%20and%20Cross-Language%20Golden%20Parity%20Harness.md), [GVI-205](GVI-205%20-%20Browser%20XLSX%20and%20Provenance-Preserving%20VCF%20Exporters.md)

## Motivation and expected outcome

Port the SnpEff TXT, VCF / BGZF `.vcf.gz`, and Flagged Genes `.xlsx`/`.csv`/`.txt` importers to clean, strongly typed TypeScript matching every schema alias and edge case of the Python `gvi.importers` package.

## Parity requirements

- **Columns & aliases (`columns.ts`):** Exact mirror of `src/gvi/columns.py` including `Trancript_ID`, `CHROM`/`POS`/`REF`/`ALT`/`QUAL`, `Gene_Name`, `Transcript_BioType`, `Exon`, `Amino_Acid_change`, `Codon_Change`, `WARNINGS`, `ERRORS`, output titles, and `DEFAULT_GENE_ID_PATTERN`.
- **SnpEff TXT (`snpeffParser.ts`):** Detect literal `# Chromo` header line, preserve literal strings (`keep_default_na=False`), drop unmapped columns, cast integer/float fields with `-1`/`-1.0` sentinels, attach `pool` and `sample`, apply filters and `select`.
- **VCF & BGZF `.vcf.gz` (`vcfParser.ts`):** Decompress multi-member BGZF/gzip streams cleanly via `fflate.gunzipSync` with decompressed-byte caps; require `TYPE`/`VARTYPE` (`VARTYPE` wins if both exist), `HOM`, and `EFF`/`ANN` (`EFF` wins if both exist); parse effect header regex `^.*: '(.+)'\s*$` split on `[|(]`; match per-allele `ALT|` entries on multi-allelic records; prefix `chr` when absent; expand `alts × samples` with expansion cap; normalize/type recognized columns individually even when unknown extra fields exist; infer missing `gene_id` from `gene_name` vs `transcript_id.split('.')[0]`; capture full `VcfSourceProvenance` (header lines, contigs, `INFO`/`FORMAT`/`FILTER`, samples, raw source bytes/records for downstream VCF export).
- **Flagged Genes (`flaggedGenes.ts`):** Parse `.xlsx` (all sheets, column A via `exceljs`), `.csv`/`.tsv`, and plain text; uppercase/strip/dedupe; apply configurable gene-ID regex (or accept any ID); outer-join sheets with boolean indicators.

## Acceptance criteria

- [ ] Pure TypeScript modules under `web/src/engine/` with zero DOM dependencies and strict `tsc --noEmit` clean.
- [ ] Unit tests covering SnpEff TXT aliases, VCF `EFF`/`ANN`/multi-allelic/BGZF `.vcf.gz`, provenance capture, flagged genes `.xlsx` + paste, and malformed input handling.
