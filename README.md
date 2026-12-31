<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/gvi-logo-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/gvi-logo.svg" />
    <img alt="Gene Variant Identifier — Multi-Pool Variant Triage, VCF Provenance, and Local-First Workspace" src="docs/assets/gvi-logo.svg" width="760" />
  </picture>
</p>

<p align="center">
  <img alt="Python 3.12-3.14" src="https://img.shields.io/badge/python-3.12%20|%203.13%20|%203.14-0f172a?style=flat-square&logo=python&logoColor=38bdf8" />
  <img alt="TypeScript Local PWA" src="https://img.shields.io/badge/web%20app-100%25%20local%20PWA-0f172a?style=flat-square&logo=typescript&logoColor=4ade80" />
  <img alt="Golden Parity Verified" src="https://img.shields.io/badge/golden%20parity-Python%20%E2%87%84%20TS%20verified-0f172a?style=flat-square&color=16a34a" />
  <img alt="Zero Upload CSP" src="https://img.shields.io/badge/data%20egress-CSP%20connect--src%20none-0f172a?style=flat-square&color=0284c7" />
  <img alt="MIT License" src="https://img.shields.io/badge/license-MIT-0f172a?style=flat-square" />
</p>

**Gene Variant Identifier (GVI)** compares genetic variants across multiple experimental pools (from SnpEff TXT or SnpEff-annotated VCF/BGZF/BCF files) to subtract shared background polymorphisms, surface candidate positional and gene-level mutations, and export publication-ready `.xlsx` workbooks or provenance-preserving, `tabix`-indexable `.vcf.gz`/`.bcf` files.

Designed for forward-genetic screens, EMS mutagenesis cohorts, bulked-segregant analysis, and multi-line comparative screens, GVI runs identically as a **modern Python CLI / container** and as a **100% local, zero-upload browser app & offline macOS desktop PWA**—verified cell-for-cell against legacy published-research golden baselines.

<p align="center">
  <img alt="Interactive Output Navigator showing multi-pool variant triage with color-coded Background, Positional Candidate, and Gene Candidate highlighting" src="docs/assets/screenshot-output-table.png" width="920" />
</p>

---

## Why researchers use GVI

In forward-genetic whole-genome resequencing (WGS) screens—such as *Arabidopsis* EMS mutagenesis across multiple M2 pools alongside unmutagenized parental lines—each sequenced mutant carries dozens to hundreds of homozygous mutations, most of which are shared parental background polymorphisms or benign calls. At the same time, modern sequencing cores deliver SnpEff/SnpSift annotations packed inside semicolon-delimited VCF `INFO` fields (`EFF`/`ANN`) rather than clean spreadsheet tables, with `Gene_ID` placement varying across reference annotations (e.g., `TAIR10.1` vs. `Ensembl`).

GVI unpacks both legacy `.snpeff` tables and raw SnpEff-annotated `.vcf`/`.vcf.gz` files into clean columns, restores explicit `Hom`/`Het` zygosity calls and normalized `Gene_ID` values, and encodes the exact multi-pool comparison logic in one reproducible, auditable step:

| Metric | Column key | Exact definition | Highlight | Biological meaning |
|---|---|---|---|---|
| **Background** | `background` | `nunique(pool \| chromo, pos) − 1` | Gray (`#808080`) | Parental or starting-background polymorphisms shared across distinct pools; separated onto `Background` and excluded from candidate summaries. |
| **Candidate: Positional** | `cand_pos` | `nunique(sample \| pool, chromo, pos) − 1` | Yellow (`#FFFA91`) | **Sibling comparisons within a pool:** recurrent hits at the exact nucleotide coordinate shared by mutants from the same M2 mutagenesis pool (non-background). |
| **Candidate: Gene** | `cand_gene` | `nunique(sample \| gene_id) − 1` | Green (`#A9E894`) | **Independent allelic convergence across pools:** distinct mutant lines hitting the same gene across independent pools (non-background). |
| **Gene Hit Homozygosity** | `cand_gene_hom_ratio` | `count(hh == Hom \| gene_id) / total` | `0%` format | Fraction of homozygous hits per gene (omitted when `hom_value` is absent). |
| **Flagged Gene** | `flagged_gene` | Join against curated genes-of-interest workbook | Dedicated sheet | Highlights hits in known pathway lists (e.g., organelle biogenesis, autophagy, hormone signaling) with optional per-pathway boolean columns. |

Row highlight precedence in both `.xlsx` and the interactive table is strictly **Background (gray) > Candidate: Positional (yellow) > Candidate: Gene (green)**.

<p align="center">
  <img alt="Gene Variant Identifier Dual-Engine Verified Architecture" src="docs/assets/architecture.svg" width="920" />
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

Optional extras: `pip install ".[xls]"` (legacy `.xls` workbooks via `xlrd`), `pip install ".[gui]"` (optional PySide6 desktop picker via `gvi-gui`).

> **Platform note:** `pysam` publishes pre-built wheels for Linux and macOS (x86_64 and ARM64). On Windows, run via WSL, Docker, or the browser web app.

#### Expected experiment layout

```text
experiment_pools/
├── gene_variant_identifier.yaml   # optional config (also auto-discovers legacy gene_compare.yaml)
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
# Auto-discovered legacy YAML config mode (fully preserved)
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

### 4. Published-research legacy compatibility

Legacy invocations remain supported without modifying historical scripts or configs:

```bash
./gene_variant_identifier.py experiment_pools/
```

Repo-local `from lib import GeneVariantIdentifier` imports also continue to work through the compatibility shim in [lib/\_\_init\_\_.py](lib/__init__.py).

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

Legacy `gene_variant_identifier.yaml` (and older `gene_compare.yaml`) files with `Filters`, `Select Columns`, `Flagged Genes Path`, and `Flagged Genes Details` (including YAML 1.1 `yes`/`no`) continue to work unchanged; explicit CLI flags override YAML keys. See [docs/filters.md](docs/filters.md) for the full operator reference and opt-in `df.gvi_filter` pandas accessor.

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

## Correctness, reproducibility & security

GVI is engineered to sit comfortably alongside established bioinformatics tooling (`bcftools`, `samtools`, `SnpEff`, `SnpSift`):

- **Golden-oracle parity:** Reference baselines were captured directly from the original Python 3.6.15 / pandas 0.23.4 runtime ([tests/golden/](tests/golden/)). Both the modernized Python 3.12–3.14 engine and the browser TypeScript engine are verified **cell-for-cell** against those snapshots on every CI run.
- **VCF header & genotype provenance:** Upstream `##contig`, `##INFO`, `##FORMAT`, `##FILTER` definitions and merged sample genotypes are carried forward into exported `.vcf`, BGZF `.vcf.gz`, and `.bcf` files alongside typed `GVI_*` INFO tags and a structured `##gene_variant_identifier=<Version=...,Date=...,Pools=...,Sources=...,Filters=...>` provenance record. Browser-exported `.vcf.gz` files use RFC 1952/SAMv1 BGZF framing verified with `pysam.tabix_index`.
- **Untrusted-input hardening:** 4 KiB chunked zip-bomb caps on gzip/BGZF and `.xlsx` ZIP decompression, structural ReDoS rejection, YAML alias-expansion caps, `Map`/`Object.hasOwn` prototype guards, spreadsheet formula-injection neutralization across `.xlsx` and `.csv` exports, and strict zero-egress browser CSP (`connect-src 'none'`).
- **Interactive performance at scale:** The pure TypeScript Web Worker engine analyzes **50,000 multi-pool variants in ~0.7–0.8 s** with zero-copy line scanning and virtualized 60 fps table rendering ([web/docs/performance-and-wasm.md](web/docs/performance-and-wasm.md)).

---

## Documentation

- [Web App & Deployment Guide](web/README.md) — local dev, offline macOS PWA, Playwright E2E, and edge WAF/rate-limiting configs.
- [Filter YAML Reference](docs/filters.md) — boolean operators, AST-validated `expr:` rules, opt-in `df.gvi_filter` accessor, and attrition audits.
- [Extending Importers & Exporters](docs/extending.md) — `VariantImporter` and `ResultExporter` protocols, plugin entry points, and VCF provenance.
- [Standard Seq-Tools Comparison](docs/seq-tools-comparison.md) — mapping GVI onto `bcftools` / `SnpSift` / `awk` and practical tradeoffs.
- [Web Performance & WASM Upgrade Seam](web/docs/performance-and-wasm.md) — 50k-variant benchmarks and >250k cohort scaling plan.
- [Changelog](CHANGELOG.md) — modernization milestones and explicit behavioral fixes from legacy v0.1.
- Planning Epics: [Modernization (GVI-001)](planning/modernization-epic/GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md) · [GUI-First & macOS Easy-Install (GVI-100)](planning/gui-first-epic/GVI-100%20-%20GUI-First%20Experience%20and%20macOS%20Easy-Install%20Epic.md) · [Public-Internet Local-First Web App (GVI-200)](planning/web-app-epic/GVI-200%20-%20Public-Internet-Safe%20Local-First%20Web%20App%20Epic.md).

---

## Development & validation

```bash
# Python lint, formatting, strict mypy, and characterization/unit tests
make check
make wheel-test

# Local web app typecheck, golden parity/security/50k benchmark, build, and Playwright E2E
cd web
npm run typecheck
npm test
npm run build
npm run test:e2e
```

---

## Citation & license

If you use Gene Variant Identifier in published research, please cite the software repository and release version:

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
