<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/gvi-logo-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/gvi-logo.svg" />
    <img alt="Gene Variant Identifier — Multi-Pool Variant Triage, VCF Provenance, and Local-First Workspace" src="docs/assets/gvi-logo.svg" width="760" />
  </picture>
</p>

<p align="center">
  <a href="https://cp-bioinfo.github.io/gene-variant-identifier/"><img alt="Try Web App (100% Offline)" src="https://img.shields.io/badge/web%20app-Launch%20Offline%20App-2563eb?style=flat-square" /></a>
  <img alt="Python 3.12+" src="https://img.shields.io/badge/python-3.12%2B-0f172a?style=flat-square&logo=python&logoColor=38bdf8" />
  <img alt="Inputs: VCF, BGZF, SnpEff" src="https://img.shields.io/badge/inputs-VCF%20|%20BGZF%20|%20SnpEff-0f172a?style=flat-square&color=16a34a" />
  <img alt="Outputs: XLSX, BGZF VCF, BCF" src="https://img.shields.io/badge/outputs-XLSX%20|%20VCF.GZ%20|%20BCF-0f172a?style=flat-square&color=0284c7" />
  <img alt="MIT License" src="https://img.shields.io/badge/license-MIT-0f172a?style=flat-square" />
</p>

> **Browser & offline macOS app:** Open **[cp-bioinfo.github.io/gene-variant-identifier](https://cp-bioinfo.github.io/gene-variant-identifier/)** to run GVI directly in your browser (works 100% offline, nothing is ever uploaded, no trackers or telemetry).

**Gene Variant Identifier (`gvi`)** is a CLI tool and Python library for comparing genetic variants across multiple experimental pools (from SnpEff-annotated VCF/BGZF/BCF or SnpEff TXT files). It subtracts shared background polymorphisms, highlights siblings/clones and enriched alleles, joins curated genes-of-interest lists, and exports formatted `.xlsx` workbooks or provenance-preserving, `tabix`-indexable `.vcf.gz`/`.bcf` files.

Use `gvi` directly from the command line, import it into Python / Jupyter / Snakemake workflows, or share the [zero-upload browser and offline macOS app](https://cp-bioinfo.github.io/gene-variant-identifier/) with wet-lab collaborators.

<p align="center">
  <img alt="Animated terminal demonstration of gvi exporting SnpEff pools to Excel and VCF pools to provenance-preserving BGZF VCF.GZ" src="docs/assets/cli-demo.gif" width="840" />
</p>

---

## How variant classification works

In forward-genetic whole-genome resequencing (WGS) screens—such as *Arabidopsis* EMS mutagenesis across multiple M2 pools alongside unmutagenized parental lines—each sequenced mutant carries dozens to hundreds of homozygous mutations, most of which are shared parental background polymorphisms or benign calls. Sequencing facilities typically deliver SnpEff/SnpSift annotations packed inside semicolon-delimited VCF `INFO` fields (`EFF`/`ANN`), with `Gene_ID` placement varying across reference annotations (e.g., `TAIR10.1` vs. `Ensembl`).

GVI unpacks both SnpEff-annotated `.vcf`/`.vcf.gz` files and tabular `.snpeff` files into clean columns, restores explicit `Hom`/`Het` zygosity calls and normalized `Gene_ID` values, and computes five classification metrics in one auditable step:

| Metric | Column key | Exact definition | Highlight | Biological meaning |
|---|---|---|---|---|
| **Background** | `background` | `nunique(pool \| chromo, pos, ref, alt) − 1` *(IUPAC het-aware)* | Gray (`#808080`) | Parental or starting-background polymorphisms shared across distinct pools; separated onto `Background` and excluded from candidate summaries. |
| **Candidate Functional Sibling/Clone** | `cand_pos` | `nunique(sample \| pool, chromo, pos, ref, alt) − 1` | Yellow (`#FFFA91`) | **Sibling/clone comparisons within a pool:** recurrent hits at the exact allele shared by mutants from the same M2 mutagenesis pool (non-background; Excel tab: `Cand. Functional Sibling_Clone`). |
| **Candidate Enriched Allele** | `cand_gene` | `nunique(sample \| gene_id, background == 0) − 1` | Green (`#A9E894`) | **Independent allelic convergence across samples:** distinct mutant lines carrying non-background hits in the same gene across the cohort. |
| **Gene Hit Homozygosity** | `cand_gene_hom_ratio` | `count(hh == Hom \| gene_id, background == 0) / total_non_bg` | `0%` format | Fraction of non-background homozygous hits per gene (omitted when `hom_value` is absent). |
| **Multiple Isoform Impacts** | `multi_isoform_impacts` | `"Y"` if `> 1` distinct `(effect_impact, effect)` for allele, else `"N"` | Column / VCF tag | Alerts you when a variant affects multiple splice isoforms with differing consequences or severity tiers (`GVI_MULTI_ISOFORM_IMPACT` in VCF). |
| **Flagged Gene** | `flagged_gene` | Join against curated genes-of-interest workbook | Dedicated sheet | Highlights non-background hits in known pathway lists (e.g., organelle biogenesis, autophagy, hormone signaling) with optional per-pathway boolean columns. |

Row highlight precedence is strictly **Background (gray) > Candidate Functional Sibling/Clone (yellow) > Candidate Enriched Allele (green)** (enforced via `stop_if_true` / mutually exclusive conditional rules).

<p align="center">
  <img alt="Gene Variant Identifier pipeline overview" src="docs/assets/architecture.svg" width="920" />
</p>

---

## Command-line interface (`gvi`)

### Installation

Requires **Python 3.12+**.

```bash
# Install with uv or pip
uv sync --frozen
# or: pip install .
```

Optional extras: `pip install ".[xls]"` (`.xls` workbook support via `xlrd`), `pip install ".[gui]"` (optional PySide6 desktop picker via `gvi-gui`).

> **Platform note:** `pysam` publishes pre-built wheels for Linux and macOS (x86_64 and ARM64). On Windows, run via WSL, Docker, or the browser app.

### Directory layout

Organize sample files into one subdirectory per pool (plus optional unmutagenized parental control pool(s)):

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

### Common CLI commands

```bash
# Workspace YAML config mode (auto-discovers gene_variant_identifier.yaml)
gvi experiment_pools/

# Explicit filter YAML, selected columns, and genes-of-interest workbook
gvi experiment_pools/ \
  --filters filters.yaml \
  --columns chromo,pos,ref,change,change_type,hh,gene_id,effect,effect_impact \
  --flagged-genes "genes of interest.xlsx" \
  --flagged-gene-details \
  --output report.xlsx

# Provenance-preserving BGZF VCF.GZ or binary BCF export (for VCF inputs)
gvi vcf_pools/ --format vcf.gz --output candidates.vcf.gz
gvi vcf_pools/ --format bcf    --output candidates.bcf

# Containerized execution
docker build -t gvi:0.2.0 .
docker run --rm -v "$PWD/experiment_pools:/data" gvi:0.2.0 /data -o /data/report.xlsx
```

---

## Python library usage

Import `gvi` directly in Jupyter notebooks, Snakemake `script:` steps, or custom Python pipelines to work with pandas DataFrames in memory or trigger formatted exports programmatically.

### Run a multi-pool comparison into pandas DataFrames

```python
from pathlib import Path
from gvi import BooleanFilterTree, GeneVariantIdentifier

tree = BooleanFilterTree.from_yaml("filters.yaml")

gvi = GeneVariantIdentifier(
    Path("experiment_pools"),
    filters=tree,
    select=["chromo", "pos", "ref", "change", "hh", "gene_id", "effect", "effect_impact"],
    flagged_genes_path=Path("genes of interest.xlsx"),
    flagged_genes_details=True,
    output_basename=Path("report.xlsx"),
)

# 1. Inspect tables in memory as pandas DataFrames (writes no files)
tables = gvi.run()
enriched_alleles = tables["Candidate Enriched Allele"]
siblings = tables["Candidate Functional Sibling/Clone"]

# 2. Or export directly to formatted .xlsx (or pass exporter_format="vcf.gz" / "bcf")
output_file = gvi.apply()
```

### Pure in-memory analysis on an existing DataFrame

```python
from gvi import analyse_variants

# Works on any DataFrame containing pool, sample, chromo, pos, gene_id, hh columns
tables = analyse_variants(variants_df, hom_value="Hom")
print(
    tables["Candidate Enriched Allele"][
        ["chromo", "pos", "gene_id", "cand_gene", "cand_gene_hom_ratio"]
    ]
)
```

### Standalone declarative DataFrame filtering & attrition audits

`gvi.filters` has zero genomics-specific dependencies and can filter any pandas DataFrame with per-rule row attrition counts or via an opt-in pandas accessor:

```python
from gvi import BooleanFilterTree
from gvi.filters.accessor import register_accessor

tree = BooleanFilterTree.from_yaml("filters.yaml")
result = tree.apply_with_audit(df)
for audit in result.audits:
    print(f"{audit.name}: {audit.before} -> {audit.after} (-{audit.dropped})")

# Opt-in DataFrame accessor
register_accessor()
filtered_df = df.gvi_filter.from_yaml("filters.yaml")
```

See [docs/extending.md](docs/extending.md) for custom `VariantImporter` / `ResultExporter` plugins and entry points.

---

## Declarative YAML filtering

Filter rules are schema-validated, run sequentially with per-rule attrition counts, support nested `and` / `or` / `not` trees, and include AST-validated `expr:` predicates:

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

Workspace `gene_variant_identifier.yaml` files containing `Filters`, `Select Columns`, `Flagged Genes Path`, and `Flagged Genes Details` are auto-discovered when present; explicit CLI flags override YAML keys. See [docs/filters.md](docs/filters.md) for the complete operator reference.

---

## Local web app, offline macOS app & `gvi-serve`

For interactive exploration or sharing with wet-lab collaborators, use the hosted browser-only PWA at **[cp-bioinfo.github.io/gene-variant-identifier](https://cp-bioinfo.github.io/gene-variant-identifier/)** or run `web/` locally. Everything executes 100% inside the browser with zero server upload (`Content-Security-Policy: ... connect-src 'none'`):

```bash
cd web
npm ci
npm run dev      # local interactive workspace on http://localhost:5173
```

- **Standalone macOS app ($0/yr, zero Gatekeeper prompts):** Open the app in **Safari on macOS 14+** and choose **File → Add to Dock…** (or **Install App** in Chrome/Edge) to run offline with local OPFS workspace persistence.
- **Multi-GB cohorts & `.bcf` bridge (`gvi-serve`):** For cohorts exceeding browser memory or binary `.bcf` files, run `gvi-serve /path/to/workspace`. It binds strictly to `127.0.0.1` on an ephemeral port with a 256-bit per-session bearer token and workspace-root path confinement so the browser UI can invoke the local Python/`pysam` engine directly.

<p align="center">
  <img alt="Interactive Output Navigator showing multi-pool variant prioritization with color-coded Background, Candidate Functional Sibling/Clone, and Candidate Enriched Allele highlighting" src="docs/assets/screenshot-output-table.png" width="880" />
</p>

<details>
<summary><strong>More workspace screenshots</strong> — Pool Ingestion, Visual/YAML Filter Builder, Genes of Interest, and Variant Inspector</summary>
<p align="center">
  <img alt="Pool Manager showing loaded multi-pool experiment and drag-and-drop workspace" src="docs/assets/screenshot-pools.png" width="860" />
  <img alt="Filter Builder showing visual rule cards and live Last Run Attrition Funnel" src="docs/assets/screenshot-filters.png" width="860" />
  <img alt="Genes of Interest Manager with Arabidopsis, Ensembl, and HGNC regex presets" src="docs/assets/screenshot-genes.png" width="860" />
  <img alt="Output Navigator with Variant Inspector drawer open showing full annotations and pathway membership" src="docs/assets/screenshot-output.png" width="860" />
</p>
</details>

---

## Pipeline integration & provenance

GVI is built to fit alongside `bcftools`, `samtools`, `SnpEff`, and `SnpSift`:

- **Upstream VCF provenance & indexing:** Carries forward `##contig`, `##INFO`, `##FORMAT`, `##FILTER` headers and merged sample genotypes into exported `.vcf`, BGZF `.vcf.gz`, and `.bcf` files, adds typed `GVI_*` INFO tags plus a `##gene_variant_identifier=<Version=...,Date=...,Pools=...,Sources=...,Filters=...>` provenance header, and synthesizes missing `##contig` lines so `tabix`/`bcftools index` works out of the box.
- **Auditable declarative filtering:** Version-controlled YAML rules with per-rule attrition counts and safe `expr:` predicates can be committed alongside pipeline configs or manuscript methods.
- **Local-only data handling:** Both the CLI and the browser/macOS app process all files locally with no remote data upload.
- **Interactive throughput:** Typical multi-pool WGS screens (~50k–100k variants) analyze in under a second locally, with virtualized table browsing and direct `.xlsx`, `.csv`, and BGZF `.vcf.gz` export ([web/docs/performance-and-wasm.md](web/docs/performance-and-wasm.md)).

---

## Documentation

- [Filter YAML Reference](docs/filters.md) — boolean operators, AST-validated `expr:` rules, opt-in `df.gvi_filter` accessor, and attrition audits.
- [Extending Importers & Exporters](docs/extending.md) — `VariantImporter` and `ResultExporter` protocols, plugin entry points, and VCF provenance.
- [Web App & Deployment Guide](web/README.md) — local dev, offline macOS PWA, Playwright E2E, and static hosting configs.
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
