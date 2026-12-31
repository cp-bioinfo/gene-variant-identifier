# GVI-100: GUI-First Experience & Frictionless macOS Install Epic

- **Status:** Ready
- **Branch:** `epic/gui-first` (stacked on `modernize` / `v0.2.0`)
- **Related Epic:** `GVI-200` (`epic/local-web-app` — shares the local-first TypeScript UI and offline engine)

## Motivation and expected outcome

Bench biologists and geneticists should be able to install and run Gene Variant Identifier on modern macOS without touching a terminal, editing raw YAML by hand, installing Python/htslib/pysam toolchains, or hitting macOS Gatekeeper quarantine blocks—and without the maintainer paying $99/year for an Apple Developer ID certificate or maintaining native Cocoa/Qt packaging pipelines.

This Epic defines a complete **GUI-first (and GUI-only capable)** workflow covering:
1. **Frictionless macOS installation** ($0/yr, zero Gatekeeper blocks, offline-capable).
2. **Pool & workspace ingestion** with drag-and-drop folder/file auto-detection and local persistence.
3. **Visual configuration & filter rule management** (structured builder synced bidirectionally with YAML, plus live per-rule attrition counts).
4. **Genes of interest (flagged genes) management** (import `.xlsx`/`.csv`/`.txt`, edit multiple pathway/gene lists inline, toggle organism regex presets, and export back to `.xlsx`).
5. **Interactive Output Navigator** (tabbed pool & summary views with virtualized multi-column sorting, filtering, search, color-coded variant badges, column toggles, and a variant detail inspector drawer).
6. **Multi-format export center** (`.xlsx`, provenance-preserving `.vcf`/`.vcf.gz`, and formula-safe `.csv`).

## Architectural decision: Offline PWA + OPFS first, optional `uvx` localhost fallback

Following cross-model architectural review of macOS Sequoia/Tahoe Gatekeeper constraints:

- **Primary delivery (GUI-only, $0/yr, zero Gatekeeper):** A **local-first Offline PWA** (built on the shared TypeScript/Web Worker engine in `GVI-200`). On macOS 14+ (Sonoma/Sequoia/Tahoe), users open the URL in Safari → **File → Add to Dock** (or Chrome → **Install App**), getting a native Dock icon, standalone window, instant updates, and full offline execution with **zero Apple Developer fees and zero Gatekeeper warnings**.
  - *Safari/WebKit constraint handled explicitly:* Safari does not support `window.showDirectoryPicker()`. The app uses universal `<input webkitdirectory>` + drag-and-drop folder ingestion (`webkitGetAsEntry`), stores active workspaces in **OPFS** (`navigator.storage.getDirectory()` + `navigator.storage.persist()`), and uses browser download export (enhancing with `showDirectoryPicker()` progressively on Chromium).
- **Secondary power-user escape hatch (`GVI-107`):** An optional `uvx` / Homebrew CLI formula launching the same UI on `127.0.0.1` backed by Python `gvi` for multi-GB cohorts, `.bcf` files, and legacy `.xls` workbooks (hardened with ephemeral bearer tokens and strict `Host`/`Origin` validation).
- **Explicitly deferred:** Un-notarized Tauri v2 / Electron `.dmg` bundles, because macOS 15+ removed the right-click → Open bypass for un-notarized apps, forcing users into System Settings workarounds or `xattr -cr` unless the maintainer pays $99/yr for Apple Developer notarization.

## Ticket index

- [ ] [GVI-101: macOS Easy-Install ADR and Zero-Notarization Distribution](GVI-101%20-%20macOS%20Easy-Install%20ADR%20and%20Zero-Notarization%20Distribution.md) — **Ready** (`blocks` `GVI-102`–`GVI-107`)
- [ ] [GVI-102: Pool Ingestion, Auto-Detection, and Workspace Persistence (OPFS)](GVI-102%20-%20Pool%20Ingestion,%20Auto-Detection,%20and%20OPFS%20Workspace%20Persistence.md) — **Ready** (`blocks` `GVI-103`, `GVI-104`, `GVI-105`)
- [ ] [GVI-103: Visual Filter Rule Builder with Round-Trip YAML Sync and Live Attrition](GVI-103%20-%20Visual%20Filter%20Rule%20Builder%20with%20Round-Trip%20YAML%20Sync%20and%20Live%20Attrition.md) — **Ready**
- [ ] [GVI-104: Genes of Interest (Flagged Genes) Manager and Workbook Editor](GVI-104%20-%20Genes%20of%20Interest%20Manager%20and%20Workbook%20Editor.md) — **Ready**
- [ ] [GVI-105: Interactive Output Navigator (Virtualized Sort, Filter, Search, Inspector)](GVI-105%20-%20Interactive%20Output%20Navigator%20with%20Virtualized%20Sort%20and%20Filter.md) — **Ready** (`blocks` `GVI-106`)
- [ ] [GVI-106: Multi-Format Local Export Center (XLSX, VCF, VCF.GZ, CSV) with Formula Safety](GVI-106%20-%20Multi-Format%20Local%20Export%20Center%20with%20Formula%20Safety.md) — **Ready**
- [ ] [GVI-107: Power-User Localhost Launcher (`uvx` / Homebrew) for Multi-GB Cohorts and BCF](GVI-107%20-%20Power-User%20Localhost%20Launcher%20for%20Multi-GB%20Cohorts%20and%20BCF.md) — **Backlog** (optional companion once core PWA ships)

## Execution sequence

```text
GVI-101 (macOS distribution ADR & PWA shell)
  └── GVI-102 (Pool ingestion + OPFS workspace persistence)
        ├── GVI-103 (Visual Filter Builder + YAML sync + attrition bar)
        ├── GVI-104 (Genes of Interest manager + .xlsx import/export)
        └── GVI-105 (Output Navigator: virtualized sort/filter/search/inspector)
              └── GVI-106 (Export center: XLSX, VCF, VCF.GZ, formula-safe CSV)
                    └── GVI-107 (Optional uvx/Homebrew localhost launcher for multi-GB & BCF)
```
