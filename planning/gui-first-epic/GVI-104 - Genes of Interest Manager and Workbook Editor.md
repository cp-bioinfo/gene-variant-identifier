# GVI-104: Genes of Interest (Flagged Genes) Manager and Workbook Editor

- **Status:** Ready
- **Parent:** [GVI-100 - GUI-First Experience and macOS Easy-Install Epic](GVI-100%20-%20GUI-First%20Experience%20and%20macOS%20Easy-Install%20Epic.md)
- **Blocked by:** [GVI-102](GVI-102%20-%20Pool%20Ingestion,%20Auto-Detection,%20and%20OPFS%20Workspace%20Persistence.md)

## Motivation and expected outcome

Currently, managing genes of interest requires creating and editing an external Excel workbook (`flagged_genes.xlsx`) where each sheet represents a pathway or gene set and column A lists gene IDs. Researchers frequently want to tweak lists, paste genes from a paper or TAIR/Ensembl search, check which IDs pass the organism regex, toggle per-sheet detail columns, and reuse those curated lists across runs.

## Acceptance criteria

- [ ] **Import sources:** Load genes of interest from `.xlsx` workbooks (all sheets, column A, matching `FlaggedGenesImporter` semantics), `.csv`/`.tsv`, or plain-text newline/comma-separated paste.
- [ ] **Multi-list / pathway manager:**
  - Create, rename, and delete named gene lists (each maps 1:1 to a sheet in `flagged_genes.xlsx` and a boolean detail column when `Flagged Genes Details` is enabled).
  - Add single genes, bulk-paste gene lists (with automatic uppercase/trim, deduplication, and non-matching ID feedback), and remove individual genes.
  - Display live counts per list and deduplicated union count across all lists.
- [ ] **Organism gene-ID pattern selector:**
  - Presets: *Arabidopsis thaliana* default (`^AT(?:[1-5]|M|C)G[0-9]{5}(?:\.[0-9]+)?$`), Ensembl (`^ENS[A-Z]*G\d+$`), Human HGNC symbol (`^[A-Z0-9][A-Z0-9-]*$`), Custom Regex, or **Accept Any ID** (regex disabled).
  - Clearly highlights entries rejected by the active regex so users immediately spot typos or mismatched organism settings.
- [ ] **Detail columns toggle:** UI switch controlling `Flagged Genes Details` (summary boolean column only vs per-list indicator columns).
- [ ] **Export workbook:** One-click download of the curated gene lists as a standard multi-sheet `flagged_genes.xlsx` compatible with both the Python CLI (`--flagged-genes`) and future GUI sessions.

## Validation and delivery

- Unit tests verifying `.xlsx` import parity with Python `FlaggedGenesImporter`, bulk paste deduplication/normalization, organism preset filtering, and `.xlsx` round-trip export.
