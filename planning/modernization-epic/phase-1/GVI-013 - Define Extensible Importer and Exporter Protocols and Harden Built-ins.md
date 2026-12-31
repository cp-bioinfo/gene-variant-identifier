# GVI-013: Define Extensible Importer and Exporter Protocols and Harden Built-ins

- **Status:** Backlog
- **Phase:** Phase 1 (Core Modernization)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-004](../bugs/GVI-004%20-%20Fix%20XlsxExporter%20Autofilter%20Off-by-One%20and%20Sheet%20Name%20Truncation.md), [GVI-005](../bugs/GVI-005%20-%20Fix%20VcfImporter%20Schema%20Fallback%20and%20Annotation%20Handling%20Bugs.md), [GVI-011](GVI-011%20-%20Upgrade%20Core%20Runtime%20to%20Python%203.12-3.14,%20Pandas%202.3-3.0,%20and%20NumPy%202.md)
- **Blocks:** [GVI-014](GVI-014%20-%20Build%20Modern%20CLI%20with%20Full%20Legacy%20YAML%20Compatibility.md), [GVI-015](GVI-015%20-%20Update%20Documentation,%20Provenance%20Logging,%20and%20Contributor%20Guides.md), [GVI-021](../phase-2/GVI-021%20-%20Implement%20Provenance-Preserving%20VCF%20Exporter.md)

## Motivation and expected outcome

Currently, `GeneVariantIdentifier.__init__` hardcodes `[VcfImporter, SnpEffImporter]` and `XlsxExporter`, mixes I/O orchestration with pure analysis, hardcodes *Arabidopsis thaliana* gene-ID regexes and `hom = 'Hom'`, and discards source VCF header metadata during import.

Defining lightweight `typing.Protocol` interfaces and a simple registry (with standard `importlib.metadata.entry_points` discovery) makes importers and exporters cleanly extensible while keeping pure DataFrame analysis decoupled from I/O. Retaining source VCF header metadata during import also lays the groundwork for provenance-preserving VCF export (`GVI-021`).

## Acceptance criteria

- [ ] `VariantImporter` and `ResultExporter` `typing.Protocol` interfaces defined, with a built-in registry and optional third-party plugin discovery via `importlib.metadata.entry_points` (`gvi.importers`, `gvi.exporters`).
- [ ] Pure analysis pipeline (`analyse` and hit/ratio computations) separated cleanly from filesystem discovery, loading, and exporting so callers can pass DataFrames directly without disk I/O.
- [ ] Configurable domain defaults with backward-compatible *Arabidopsis* defaults:
  - Gene-ID regex configurable (defaulting to the unified `^AT(?:[1-5]|M|C)G[0-9]{5}(?:\.[0-9]+)?$` pattern, with an option to disable regex filtering for arbitrary organism gene IDs).
  - Homozygous value configurable (defaulting to `'Hom'`, resolving the `# TODO: make expected value configurable` in `lib/columns.py`).
- [ ] **VCF provenance capture:** `VcfImporter` captures and attaches source VCF header metadata (contigs, `INFO`/`FORMAT`/`FILTER` definitions, source header lines, and file paths) to an import provenance object alongside the DataFrame so downstream exporters (`GVI-021`) and logs can carry provenance forward without re-parsing headers from scratch.
- [ ] Built-in `SnpEffImporter`, `VcfImporter`, `FlaggedGenesImporter`, and `XlsxExporter` conform to the protocols and emit structured `logging` messages instead of `print(...)`.
- [ ] `GeneVariantIdentifier` accepts injected importers/exporters/filter/config while preserving `GeneVariantIdentifier(pool_root)` legacy construction.

## Validation and delivery

- Unit tests verifying custom importer/exporter registration (both direct injection and entry-point discovery), non-Arabidopsis gene IDs, configurable `hom` value, pure in-memory analysis without disk I/O, and VCF header metadata capture.
- Golden characterization tests continue to pass unchanged.
- Land as focused commit(s) referencing `GVI-013`.
