# Gene Variant Identifier

Compare multiple pools of genetic variants (from SnpEff TXT or SnpEff-annotated VCF inputs) to filter out background mutations, identify candidate positional and gene-level mutations, and export formatted `.xlsx` reports.

## How variant classification works

Given a directory of pool subdirectories (each containing one or more sample files), Gene Variant Identifier computes:

- **Background (`background`):** Distinct pools minus one sharing `(chromo, pos)`. Rows with `background > 0` are highlighted gray (`#808080`), listed on the `Background` sheet, and excluded from candidate and flagged-gene summary sheets.
- **Candidate: Positional (`cand_pos`):** Distinct samples minus one sharing `(pool, chromo, pos)` **within each pool**. Highlighted yellow (`#FFFA91`).
- **Candidate: Gene (`cand_gene`):** Distinct samples minus one sharing `gene_id` **across all pools**. Highlighted green (`#A9E894`).
- **Gene Hit Homozygosity (`cand_gene_hom_ratio`):** Fraction of variant rows per `gene_id` matching the homozygous value (default `Hom`), formatted as `0%`.
- **Flagged Gene (`flagged_gene`):** Optional join against an Excel workbook of genes of interest (one or more sheets, column A).

## Installation

Requires **Python 3.12+** (tested on 3.12–3.14).

```bash
uv sync --frozen
# or via pip:
pip install .
```

Optional extras:

- `pip install ".[xls]"` — support legacy `.xls` flagged-gene workbooks (`xlrd`).
- `pip install ".[gui]"` — optional Qt desktop file picker (`PySide6`).

> **Platform note:** `pysam` publishes pre-built wheels for Linux and macOS (x86_64 and ARM64). On Windows, run inside WSL or a Linux container.

## Quickstart

### Directory layout

```text
experiment_pools/
├── gene_variant_identifier.yaml   # optional legacy config (auto-discovered)
├── flagged_genes.xlsx             # optional workbook of genes of interest
├── pool_1/
│   ├── sample_a.txt               # SnpEff TXT or SnpEff-annotated VCF
│   └── sample_b.txt
└── pool_2/
    └── sample_c.vcf
```

### Modern CLI usage

```bash
# Legacy auto-discovered config mode (fully preserved):
gvi experiment_pools/

# Decoupled filter-only YAML + explicit CLI flags:
gvi experiment_pools/ \
  --filters filters.yaml \
  --columns chromo,pos,ref,change,change_type,hh,gene_id,effect,effect_impact \
  --flagged-genes flagged_genes.xlsx \
  --flagged-gene-details \
  --output report.xlsx

# Provenance-preserving VCF / VCF.GZ / BCF export (for VCF inputs):
gvi vcf_pools/ --format vcf.gz --output candidates.vcf.gz

# Optional desktop GUI (requires `pip install ".[gui]"`):
gvi-gui
```

Legacy `./gene_variant_identifier.py <pool_root>` invocation and `from lib import GeneVariantIdentifier` repo-local imports remain supported for published-research compatibility.

### Example filter YAML

```yaml
- name: Minimum Quality
  include:
    column: qual
    ge: 30.0
- name: Exclude Synonymous
  exclude:
    column: effect
    eq: SYNONYMOUS_CODING
- name: High or Moderate Impact
  include:
    or:
      - column: effect_impact
        eq: HIGH
      - column: effect_impact
        eq: MODERATE
```

Legacy `gene_variant_identifier.yaml` files containing `Filters`, `Select Columns`, `Flagged Genes Path`, and `Flagged Genes Details` continue to work without modification; explicit CLI flags override YAML values.

## Documentation

- [Filter YAML Reference](docs/filters.md) — boolean operators, AST-validated `expr:` rules, opt-in `df.gvi_filter` accessor, and per-rule attrition audits.
- [Extending Importers & Exporters](docs/extending.md) — `VariantImporter` and `ResultExporter` protocols, plugin entry points, and VCF provenance.
- [Standard Seq-Tools Comparison](docs/seq-tools-comparison.md) — mapping GVI onto `bcftools` / `SnpSift` / `awk` and practical tradeoffs.
- [Changelog](CHANGELOG.md) — modernization milestones and explicit behavioral fixes from the legacy Python 3.6 version.
- [Modernization Roadmap](planning/modernization-epic/GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md) — completed initiative and ticket index.

## Development

```bash
make check       # uv lock --check, ruff check/format, mypy, pytest
make wheel-test  # build wheel and run pytest against the installed wheel
```
