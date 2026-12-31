# GVI-102: Pool Ingestion, Auto-Detection, and Workspace Persistence (OPFS)

- **Status:** Ready
- **Parent:** [GVI-100 - GUI-First Experience and macOS Easy-Install Epic](GVI-100%20-%20GUI-First%20Experience%20and%20macOS%20Easy-Install%20Epic.md)
- **Blocked by:** [GVI-101](GVI-101%20-%20macOS%20Easy-Install%20ADR%20and%20Zero-Notarization%20Distribution.md)
- **Blocks:** `GVI-103`, `GVI-104`, `GVI-105`

## Motivation and expected outcome

Users currently organize files into pool subdirectories on disk and pass a folder path on the CLI. A GUI-first experience should let users drop a whole experiment folder (or pick files one pool at a time), automatically infer pool structure, file formats (`SnpEff TXT`, `VCF`, `VCF.GZ`), legacy `gene_variant_identifier.yaml`, and `flagged_genes.xlsx`, and resume their workspace cleanly across reloads without re-uploading.

## Acceptance criteria

- [ ] Drag-and-drop ingestion supporting both whole folders (`DataTransferItem.webkitGetAsEntry` recursive walk + `<input webkitdirectory>` fallback for Safari/WebKit) and individual files assigned to named pools.
- [ ] Automatic file role detection:
  - `gene_variant_identifier.yaml` / `*.yaml` → pre-populates Filter Builder, Select Columns, and Flagged Genes settings.
  - `*.xlsx` flagged-genes workbook → pre-populates Genes of Interest manager.
  - SnpEff TXT (`# Chromo` header) and VCF / BGZF `.vcf.gz` (`##fileformat=VCF`) → grouped by parent folder name as pool ID (editable in UI, sorted naturally via `natsort`).
  - Unrecognized files are surfaced in an "Ignored files" notice rather than failing silently.
- [ ] Built-in **"Load Demo Dataset"** buttons (SnpEff multi-pool demo + VCF multi-pool demo using the repo's synthetic fixtures) so new users can explore the full workflow immediately without local files.
- [ ] Local workspace persistence using OPFS / IndexedDB (storing config, filter rules, flagged genes, and workspace metadata locally on device with a one-click "Reset Workspace" button).
- [ ] Clear display of total files, pools, estimated uncompressed size, and configured client-side memory guardrails before running.

## Validation and delivery

- Unit tests covering folder path → pool assignment, legacy YAML auto-detection, ignored-file reporting, and natural pool sorting.
- Manual drag-and-drop verification on both Chromium and Safari/WebKit.
