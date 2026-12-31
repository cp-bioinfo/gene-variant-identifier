<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/gvi-logo-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/gvi-logo.svg" />
    <img alt="Gene Variant Identifier — Multi-Pool Variant Triage, VCF Provenance, and Local-First Workspace" src="docs/assets/gvi-logo.svg" width="760" />
  </picture>
</p>

<p align="center">
  <img alt="Python 3.12+" src="https://img.shields.io/badge/python-3.12%2B-0f172a?style=flat-square&logo=python&logoColor=38bdf8" />
  <img alt="Inputs: VCF, BGZF, SnpEff" src="https://img.shields.io/badge/inputs-VCF%20|%20BGZF%20|%20SnpEff-0f172a?style=flat-square&color=16a34a" />
  <img alt="Outputs: XLSX, BGZF VCF, BCF" src="https://img.shields.io/badge/outputs-XLSX%20|%20VCF.GZ%20|%20BCF-0f172a?style=flat-square&color=0284c7" />
  <img alt="Offline Web & macOS App" src="https://img.shields.io/badge/UI-offline%20web%20%26%20macOS%20app-0f172a?style=flat-square" />
  <img alt="MIT License" src="https://img.shields.io/badge/license-MIT-0f172a?style=flat-square" />
</p>

**Gene Variant Identifier (GVI)** compares genetic variants across multiple experimental pools (from SnpEff TXT or SnpEff-annotated VCF/BGZF/BCF files) to subtract shared background polymorphisms, highlight sibling positional hits and across-pool candidate genes, and export formatted `.xlsx` workbooks or provenance-preserving, `tabix`-indexable `.vcf.gz`/`.bcf` files.

Drop `gvi` straight into a shell, Snakemake/Nextflow, or Docker pipeline—or give wet-lab collaborators the local browser and offline macOS Dock app so they can filter, sort, and inspect variant tables interactively with zero file upload.

<p align="center">
  <img alt="Interactive Output Navigator showing multi-pool variant triage with color-coded Background, Positional Candidate, and Gene Candidate highlighting" src="docs/assets/screenshot-output-table.png" width="920" />
</p>

---

## Why researchers use GVI

In forward-genetic whole-genome resequencing (WGS) screens—such as *Arabidopsis* EMS mutagenesis across multiple M2 pools alongside unmutagenized parental lines—each sequenced mutant carries dozens to hundreds of homozygous mutations, most of which are shared parental background polymorphisms or benign calls. At the same time, modern sequencing cores deliver SnpEff/SnpSift annotations packed inside semicolon-delimited VCF `INFO` fields (`EFF`/`ANN`) rather than clean spreadsheet tables, with `Gene_ID` placement varying across reference annotations (e.g., `TAIR10.1` vs. `Ensembl`).

GVI unpacks both tabular `.snpeff` files and SnpEff-annotated `.vcf`/`.vcf.gz` files into clean columns, restores explicit `Hom`/`Het` zygosity calls and normalized `Gene_ID` values, and encodes the exact multi-pool comparison logic in one reproducible, auditable step:

| Metric | Column key | Exact definition | Highlight | Biological meaning |
|---|---|---|---|---|
| **Background** | `background` | `nunique(pool \| chromo, pos) − 1` | Gray (`#808080`) | Parental or starting-background polymorphisms shared across distinct pools; separated onto `Background` and excluded from candidate summaries. |
| **Candidate: Positional** | `cand_pos` | `nunique(sample \| pool, chromo, pos) − 1` | Yellow (`#FFFA91`) | **Sibling comparisons within a pool:** recurrent hits at the exact nucleotide coordinate shared by mutants from the same M2 mutagenesis pool (non-background). |
| **Candidate: Gene** | `cand_gene` | `nunique(sample \| gene_id) − 1` | Green (`#A9E894`) | **Independent allelic convergence across pools:** distinct mutant lines hitting the same gene across independent pools (non-background). |
| **Gene Hit Homozygosity** | `cand_gene_hom_ratio` | `count(hh == Hom \| gene_id) / total` | `0%` format | Fraction of homozygous hits per gene (omitted when `hom_value` is absent). |
| **Flagged Gene** | `flagged_gene` | Join against curated genes-of-interest workbook | Dedicated sheet | Highlights hits in known pathway lists (e.g., organelle biogenesis, autophagy, hormone signaling) with optional per-pathway boolean columns. |

Row highlight precedence in both `.xlsx` and the interactive table is strictly **Background (gray) > Candidate: Positional (yellow) > Candidate: Gene (green)**.

<p align="center">
  <img alt="Gene Variant Identifier pipeline overview" src="docs/assets/architecture.svg" width="920" />
</p>

---

## CLI in action

<p align="center">
  <img alt="Animated terminal demonstration of gvi exporting SnpEff pools to Excel and VCF pools to provenance-preserving BGZF VCF.GZ" src="docs/assets/cli-demo.gif" width="840" />
</p>

---

## Quickstart

### 1. Local-First Web App & Offline macOS Dock App (zero install, zero upload)

Run the full GUI-first workspace locally—drag in an experiment folder, visually build or edit YAML filters, manage genes-of-interest workbooks, explore thousands of rows at 60 fps, and export formatted `.xlsx`, filtered `.csv`, or `tabix`-compatible BGZF `.vcf.gz`:

```bash
cd web
npm ci
npm run dev      # interactive workspace on http://localhost:5173
```

- **Easy macOS desktop install ($0/yr, zero Gatekeeper quarantine):** Open the hosted or local web app in **Safari on macOS 14+** and choose **File → Add to Dock…** (or **Install App** in Chrome/Edge). GVI runs offline as a standalone app with local OPFS workspace persistence and pre-cached Web Worker assets.
- **Public-Internet safety by construction:** Served strictly as static assets with `Content-Security-Policy: ... connect-src 'none'` ([web/public/_headers](web/public/_headers)). Genomic files never leave the user's machine. See [web/README.md](web/README.md) and [web/deploy/](web/deploy/) for Cloudflare Pages / Nginx edge rate-limiting configs.

### 2. Modern Python CLI (Linux, macOS, Docker, HPC)

Requires **Python 3.12+** (tested on 3.12, 3.13, and 3.14).

```bash
# Install with uv (recommended) or pip
uv sync --frozen
# or: pip install .
```

Optional extras: `pip install ".[xls]"` (`.xls` workbook support via `xlrd`), `pip install ".[gui]"` (optional PySide6 desktop picker via `gvi-gui`).

> **Platform note:** `pysam` publishes pre-built wheels for Linux and macOS (x86_64 and ARM64). On Windows, run via WSL, Docker, or the browser web app.

#### Expected experiment layout

```text
experiment_pools/
├── gene_variant_identifier.yaml   # optional workspace config (auto-discovered)
├── genes of interest.xlsx         # optional multi-sheet genes of interest workbook
├── Parental_Control/              # unmutagenized wild-type / starting background line(s)
│   └── control.filter.snp.snpEff.vcf
├── M2_Pool_1/                     # sibling mutants isolated from the same mutagenesis pool
│   ├── mutant_a.snpeff            # SnpEff TXT/TSV or SnpEff-annotated VCF / BGZF .vcf.gz
│   └── mutant_b.snpeff
└── M2_Pool_2/                     # independent mutagenesis pool for across-pool gene convergence
    └── mutant_c.vcf.gz
```

#### Common commands

```bash
# Workspace YAML config mode (auto-discovers gene_variant_identifier.yaml)
gvi experiment_pools/

# Decoupled filter YAML + explicit CLI flags
gvi experiment_pools/ \
  --filters filters.yaml \
  --columns chromo,pos,ref,change,change_type,hh,gene_id,effect,effect_impact \
  --flagged-genes flagged_genes.xlsx \
  --flagged-gene-details \
  --output report.xlsx

# Provenance-preserving BGZF VCF.GZ or binary BCF export (for VCF inputs)
gvi vcf_pools/ --format vcf.gz --output candidates.vcf.gz
gvi vcf_pools/ --format bcf    --output candidates.bcf

# Containerized execution
docker build -t gvi:0.2.0 .
docker run --rm -v "$PWD/experiment_pools:/data" gvi:0.2.0 /data -o /data/report.xlsx
```

### 3. Power-user localhost bridge (`gvi-serve`) for multi-GB cohorts & `.bcf`

For cohorts exceeding browser memory (>250 MiB compressed) or binary `.bcf` files, `gvi-serve` binds strictly to `127.0.0.1` on an ephemeral port with a 256-bit per-session bearer token, strict `Host`/`Origin` CSRF protection, and workspace-root path confinement:

```bash
gvi-serve /path/to/experiment_workspace
```

---

## Declarative YAML filtering

Filter rules are validated with **Pydantic v2** (Python) and **Zod v4** (TypeScript), run sequentially with per-rule attrition audit counts, support compound `and` / `or` / `not` trees, and include AST-validated `expr:` predicates with zero `eval()` execution:

```yaml
- name: Protein Coding Only
  include:
    column: bio_type
    eq: protein_coding
- name: EMS Transitions Only (C>T or G>A, including IUPAC ambiguity codes)
  include:
    or:
      - and:
          - { column: ref, eq: C }
          - { column: change, matches: "^[TYWKBDH]$" }
      - and:
          - { column: ref, eq: G }
          - { column: change, matches: "^[ARWMDHV]$" }
- name: Exclude Synonymous & Intergenic
  include:
    column: effect
    ne: SYNONYMOUS_CODING
- name: Exclude Upstream & Untranslated Regions
  exclude:
    or:
      - { column: effect, startswith: UPSTREAM }
      - { column: effect, startswith: UTR }
- name: Nuclear Chromosomes 1-5 Only
  include:
    column: chromo
    matches: "^.*[1-5]$"
- name: Safe Expression Predicate
  include:
    expr: "10 < qual < 200 and effect in ('STOP_GAINED', 'SPLICE_SITE_ACCEPTOR')"
```

Workspace `gene_variant_identifier.yaml` files with `Filters`, `Select Columns`, `Flagged Genes Path`, and `Flagged Genes Details` are auto-discovered when present; explicit CLI flags override YAML keys. See [docs/filters.md](docs/filters.md) for the full operator reference and opt-in `df.gvi_filter` pandas accessor.

---

## Interactive workspace tour

<details open>
<summary><strong>1. Pool Ingestion &amp; Auto-Detection</strong> — Drag and drop an experiment folder or individual SnpEff/VCF files</summary>
<p align="center">
  <img alt="Pool Manager showing loaded multi-pool experiment and drag-and-drop workspace" src="docs/assets/screenshot-pools.png" width="880" />
</p>
</details>

<details>
<summary><strong>2. Bidirectional Visual &amp; YAML Filter Builder</strong> — Live rule cards synchronized with YAML plus per-rule attrition funnel</summary>
<p align="center">
  <img alt="Filter Builder showing visual rule cards and live Last Run Attrition Funnel" src="docs/assets/screenshot-filters.png" width="880" />
</p>
</details>

<details>
<summary><strong>3. Genes of Interest Manager</strong> — Organism gene-ID presets, regex validation, and multi-pathway workbook export</summary>
<p align="center">
  <img alt="Genes of Interest Manager with Arabidopsis, Ensembl, and HGNC regex presets" src="docs/assets/screenshot-genes.png" width="880" />
</p>
</details>

<details>
<summary><strong>4. Variant Inspector Drawer</strong> — Click any row in the virtualized Output Navigator for full metadata &amp; VCF provenance</summary>
<p align="center">
  <img alt="Output Navigator with Variant Inspector drawer open showing full annotations and pathway membership" src="docs/assets/screenshot-output.png" width="880" />
</p>
</details>

---

## Pipeline integration & provenance

GVI is designed to drop cleanly into standard sequencing workflows alongside `bcftools`, `samtools`, `SnpEff`, and `SnpSift`:

- **Upstream VCF provenance & indexing:** Carries forward `##contig`, `##INFO`, `##FORMAT`, `##FILTER` headers and merged sample genotypes into exported `.vcf`, BGZF `.vcf.gz`, and `.bcf` files, adds typed `GVI_*` INFO tags plus a `##gene_variant_identifier=<Version=...,Date=...,Pools=...,Sources=...,Filters=...>` provenance header, and synthesizes missing `##contig` lines so `tabix`/`bcftools index` works out of the box.
- **Auditable declarative filtering:** Version-controlled YAML rules with per-rule attrition counts and safe `expr:` predicates can be committed alongside pipeline configs or manuscript methods.
- **Zero-upload local UI & multi-GB bridge:** The browser and macOS Dock app process files locally in memory with no server upload (`connect-src 'none'`), while `gvi-serve` connects the same UI to a loopback-only (`127.0.0.1`) Python/`pysam` process for multi-GB `.vcf.gz`/`.bcf` cohorts.
- **Interactive throughput:** Typical multi-pool WGS screens (~50k–100k variants) analyze in under a second locally, with virtualized table browsing and direct `.xlsx`, `.csv`, and BGZF `.vcf.gz` export ([web/docs/performance-and-wasm.md](web/docs/performance-and-wasm.md)).

---

## Documentation

- [Web App & Deployment Guide](web/README.md) — local dev, offline macOS PWA, Playwright E2E, and edge WAF/rate-limiting configs.
- [Filter YAML Reference](docs/filters.md) — boolean operators, AST-validated `expr:` rules, opt-in `df.gvi_filter` accessor, and attrition audits.
- [Extending Importers & Exporters](docs/extending.md) — `VariantImporter` and `ResultExporter` protocols, plugin entry points, and VCF provenance.
- [Standard Seq-Tools Comparison](docs/seq-tools-comparison.md) — mapping GVI onto `bcftools` / `SnpSift` / `awk` and practical tradeoffs.
- [Web Performance & WASM Upgrade Seam](web/docs/performance-and-wasm.md) — 50k-variant benchmarks and >250k cohort scaling plan.
- [Changelog](CHANGELOG.md) — release history and notable changes.

---

## Development & validation

```bash
# Python lint, typecheck, and test suite
make check
make wheel-test

# Web app typecheck, unit tests, production build, and Playwright E2E
cd web
npm run typecheck
npm test
npm run build
npm run test:e2e
```

---

## Citation & license

If you use Gene Variant Identifier in your research, please cite:

```bibtex
@software{gene_variant_identifier,
  author  = {Phillips, Chris},
  title   = {{Gene Variant Identifier}: Multi-pool genetic variant comparison and provenance-preserving triage},
  version = {0.2.0},
  url     = {https://github.com/cp-bioinfo/gene-variant-identifier},
  license = {MIT}
}
```

Released under the [MIT License](LICENSE).
