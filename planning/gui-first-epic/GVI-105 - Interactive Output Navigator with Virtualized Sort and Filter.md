# GVI-105: Interactive Output Navigator (Virtualized Sort, Filter, Search, Inspector)

- **Status:** Ready
- **Parent:** [GVI-100 - GUI-First Experience and macOS Easy-Install Epic](GVI-100%20-%20GUI-First%20Experience%20and%20macOS%20Easy-Install%20Epic.md)
- **Blocked by:** [GVI-102](GVI-102%20-%20Pool%20Ingestion,%20Auto-Detection,%20and%20OPFS%20Workspace%20Persistence.md)
- **Blocks:** [GVI-106](GVI-106%20-%20Multi-Format%20Local%20Export%20Center%20with%20Formula%20Safety.md)

## Motivation and expected outcome

Opening a multi-sheet `.xlsx` report in Excel just to sort, filter, search, and cross-reference candidate mutations slows down iterative exploration—especially when tweaking filter thresholds or flagged gene lists. A built-in Output Navigator turns GVI into a complete interactive exploration environment where users inspect every pool and summary table directly inside the app before exporting.

## Acceptance criteria

- [ ] **Workbook sheet tabs:** Switch instantaneously between natural-sorted pool sheets (`pool_1`, `pool_2`, `pool_10`, ...) and summary sheets (`Background`, `Candidate: Positional`, `Candidate: Gene`, `Flagged Gene`), each showing its live row count badge and filtered count (`showing X of Y`).
- [ ] **High-performance virtualized data grid (`@tanstack/react-table` + `@tanstack/react-virtual`):**
  - Smooth 60fps scrolling on 50k–100k+ rows using fixed row height and sticky headers.
  - Multi-column sorting (click header to sort asc/desc/clear; shift-click for secondary sort) with numeric-aware sorting for `pos`, `background`, `cand_pos`, `cand_gene`, `cand_gene_hom_ratio`, and sample counts.
  - Global instant search across chromosome, position, gene ID, gene name, transcript, and effect.
  - Per-column filter controls (text contains / exact / numeric min-max bounds) and quick classification filter chips (`All`, `Background`, `Positional Candidates`, `Gene Candidates`, `Flagged Genes`, `Hom Only`, `High Impact`).
  - Column visibility picker and column pinning (e.g., pin `Chromo`, `Position`, `Gene_ID` while scrolling sample columns).
- [ ] **Visual parity with Excel highlighting:** Subtle, accessible row tinting & status badges matching the published color semantics (`Background` gray `#808080`, `Candidate: Positional` yellow `#FFFA91`, `Candidate: Gene` green `#A9E894`) plus `0%` formatted homozygosity ratios.
- [ ] **Variant Detail Inspector drawer:** Clicking any row opens a side panel showing all fields for that variant, per-sample hit breakdown (for pool pivot sheets), matched flagged-gene pathways, and source VCF provenance when available.
- [ ] **Quick summary KPI bar:** Top-level cards showing total surviving variants, background loci, positional candidates, unique candidate genes, and flagged gene hits.

## Validation and delivery

- Component and integration tests verifying sheet switching, sorting, global search, quick-filter chips, column filtering, and detail inspector selection.
- Benchmark test verifying smooth rendering/filtering on a synthetic 50,000-row dataset without blocking the UI thread.
