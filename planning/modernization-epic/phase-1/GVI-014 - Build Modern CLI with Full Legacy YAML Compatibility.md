# GVI-014: Build Modern CLI with Full Legacy YAML Compatibility

- **Status:** Done
- **Phase:** Phase 1 (Core Modernization)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-012](GVI-012%20-%20Harden%20Declarative%20Filter%20Engine%20with%20Typed%20Validation%20and%20Diagnostics.md), [GVI-013](GVI-013%20-%20Define%20Extensible%20Importer%20and%20Exporter%20Protocols%20and%20Harden%20Built-ins.md)
- **Blocks:** [GVI-015](GVI-015%20-%20Update%20Documentation,%20Provenance%20Logging,%20and%20Contributor%20Guides.md)
- **Relates to:** [GVI-020](../phase-2/GVI-020%20-%20Redesign%20Decoupled%20GUI%20App.md)

## Motivation and expected outcome

Currently `gene_variant_identifier.py` accepts only a single positional `pool_root` argument (or pops up a Qt folder dialog) and reads every setting (`Filters`, `Select Columns`, `Flagged Genes Path`, `Flagged Genes Details`) from a single `gene_variant_identifier.yaml` inside `pool_root`.

A proper CLI (built with `typer` or `click`) lets users decouple reusable filter YAML files from per-run options (selected columns, flagged genes, output path/format, verbosity) while keeping legacy published-research invocations working without modification.

## Acceptance criteria

- [x] Installed console entry point (`gene-variant-identifier`, plus short alias `gvi`) defined in `[project.scripts]`.
- [x] CLI parameters supported:
  - `pool_root` positional argument (directory of pool subdirectories).
  - `--filters PATH` (path to filter-only or legacy config YAML; defaults to auto-discovered `<pool_root>/gene_variant_identifier.yaml` when omitted).
  - `--columns COL` (repeatable / comma-separated list of column keys) and `--columns-file PATH` (one column key per line, ignoring blank/comment lines); clear error if both conflict or contain unrecognized column keys (listing valid keys).
  - `--flagged-genes PATH` and `--flagged-gene-details / --no-flagged-gene-details`.
  - `--output PATH` (output file path `.xlsx` or basename override; defaults to current `<pool_root>.<timestamp>.xlsx` naming).
  - `--format` (default `xlsx`; extensible via exporter registry).
  - `--gene-id-pattern` (optional override for organism gene-ID regex), `--hom-value`, and `--verbose` / `--quiet` logging flags.
  - `--version` flag printing package version.
- [x] **Precedence & legacy compatibility:** Explicit CLI flags override values from `gene_variant_identifier.yaml`. A legacy `<pool_root>/gene_variant_identifier.yaml` containing all four original keys continues to work out of the box when running `gene-variant-identifier <pool_root>`, `gvi <pool_root>`, or `./gene_variant_identifier.py <pool_root>`.
- [x] A filter-only YAML (containing only `Filters:` or a top-level filter rule list) works cleanly when output columns and optional flagged-gene settings are supplied via CLI flags.
- [x] Non-zero exit codes with concise, user-facing error messages on invalid directories, missing pools, bad YAML, or unknown columns (without raw tracebacks unless `--verbose` is set).

## Validation and delivery

- End-to-end CLI tests (via `CliRunner` + subprocess smoke test on the installed wheel) verifying legacy YAML mode, filter-only YAML + CLI flags, `--columns` vs `--columns-file`, flag override precedence, and error exit codes.
- Land as focused commit(s) referencing `GVI-014`.
