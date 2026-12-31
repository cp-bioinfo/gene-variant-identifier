# GVI-106: Multi-Format Local Export Center (XLSX, VCF, VCF.GZ, CSV) with Formula Safety

- **Status:** Ready
- **Parent:** [GVI-100 - GUI-First Experience and macOS Easy-Install Epic](GVI-100%20-%20GUI-First%20Experience%20and%20macOS%20Easy-Install%20Epic.md)
- **Blocked by:** [GVI-105](GVI-105%20-%20Interactive%20Output%20Navigator%20with%20Virtualized%20Sort%20and%20Filter.md)
- **Relates to:** `GVI-205`

## Motivation and expected outcome

After exploring results in the Output Navigator, users need one-click exports for collaborators (`.xlsx`), downstream bioinformatics tools (`.vcf` / `.vcf.gz` carrying forward upstream VCF headers and GVI provenance), and ad-hoc scripting (`.csv` of the currently filtered view)—all generated 100% locally in the browser with formula-injection protection.

## Acceptance criteria

- [ ] **Full Formatted `.xlsx` Report:** Generates a multi-sheet workbook matching Python `XlsxExporter` (sanitized/deduped ≤31-char sheet names, column titles, freeze panes `A2`, full autofilter range, `0%` number format on `Gene Hit Homozygosity`, gray/yellow/green conditional formatting, and literal-string cell typing so values starting with `=`, `+`, `-`, `@` cannot execute as Excel formulas).
- [ ] **Provenance-Preserving `.vcf` & `.vcf.gz` Export:** Available whenever source inputs include VCF files (disabled with explanatory tooltip on SnpEff TXT-only runs). Carries forward upstream VCF headers, merged per-sample genotypes, typed `GVI_*` `INFO` tags, and `##gene_variant_identifier=<...>` provenance metadata.
- [ ] **Current-View `.csv` / `.tsv` Export:** Exports the active Output Navigator sheet respecting current sort and filter state, neutralizing spreadsheet formula injection (`=`, `+`, `-`, `@`, `\t`, `\r`).
- [ ] **Reproducible Config Bundle Export:** One-click export of active filter YAML and curated `flagged_genes.xlsx` so GUI analyses can be reproduced verbatim on the Python CLI (`gvi`).

## Validation and delivery

- Unit tests reading back exported `.xlsx`, `.vcf`, `.vcf.gz`, and `.csv` buffers to verify formatting, provenance headers, and formula-injection neutralization.
