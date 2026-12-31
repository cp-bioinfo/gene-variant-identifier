# GVI-205: Browser XLSX and Provenance-Preserving VCF Exporters

- **Status:** Ready
- **Parent:** [GVI-200 - Public-Internet-Safe Local-First Web App Epic](GVI-200%20-%20Public-Internet-Safe%20Local-First%20Web%20App%20Epic.md)
- **Blocked by:** [GVI-204](GVI-204%20-%20Multi-Pool%20Analysis%20Engine%20and%20Cross-Language%20Golden%20Parity%20Harness.md)
- **Blocks:** [GVI-207](GVI-207%20-%20GUI-First%20React%20and%20TypeScript%20App%20for%20Config,%20Flagged%20Genes,%20and%20Output%20Navigator.md)

## Motivation and expected outcome

Generate full publication-ready `.xlsx` workbooks, provenance-preserving `.vcf` / `.vcf.gz` files, and formula-safe `.csv` files entirely client-side inside the browser with zero server round-trips.

## Acceptance criteria

- [ ] **Browser `xlsxExporter.ts` (`exceljs` `writeBuffer()`):**
  - Sanitized and deduplicated sheet names (`<= 31` chars, matching Python `XlsxExporter`).
  - Renamed human-readable column headers, column width 15, `0%` number format on `Gene Hit Homozygosity`, frozen top row (`A2`), full autofilter range (`A1:<end>`), and gray/yellow/green formula conditional formatting rules (`=$<col>2>0`).
  - Literal string typing / formula-injection neutralization so untrusted values starting with `=`, `+`, `-`, `@` never execute in Excel.
- [ ] **Browser `vcfExporter.ts`:**
  - Rejects non-VCF runs with an actionable error.
  - Merges upstream VCF header records (`##contig`, `##FILTER`, `##INFO`, `##FORMAT`, `##source`, command lines) and samples across pools, adds typed `GVI_*` `INFO` definitions and `##gene_variant_identifier=<...>` provenance metadata, preserves original per-sample `FORMAT`/`GT` calls (filling absent pool samples with `./.`), coordinate-sorts records, and emits `.vcf` or gzip/BGZF `.vcf.gz` via `fflate`.
- [ ] **Browser `csvExporter.ts`:** Neutralizes spreadsheet formula injection (`=`, `+`, `-`, `@`, `\t`, `\r`) and outputs clean RFC 4180 CSV.

## Validation and delivery

- Vitest tests round-tripping generated `.xlsx` buffers through `exceljs` and `.vcf`/`.vcf.gz` buffers through `vcfParser` + `fflate.gunzipSync`, plus explicit formula-injection test cases.
