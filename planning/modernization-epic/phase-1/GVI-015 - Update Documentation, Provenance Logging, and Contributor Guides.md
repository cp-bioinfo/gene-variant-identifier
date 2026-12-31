# GVI-015: Update Documentation, Provenance Logging, and Contributor Guides

- **Status:** Done
- **Phase:** Phase 1 (Core Modernization)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-013](GVI-013%20-%20Define%20Extensible%20Importer%20and%20Exporter%20Protocols%20and%20Harden%20Built-ins.md), [GVI-014](GVI-014%20-%20Build%20Modern%20CLI%20with%20Full%20Legacy%20YAML%20Compatibility.md)
- **Relates to:** [GVI-021](../phase-2/GVI-021%20-%20Implement%20Provenance-Preserving%20VCF%20Exporter.md), [GVI-023](../phase-2/GVI-023%20-%20Distribution%20Packaging%20and%20Standard%20Seq-Tools%20Pipeline%20Comparison.md)

## Motivation and expected outcome

The repository's `README.md` is 8 lines long and points to an external roadmap link, with no example `gene_variant_identifier.yaml`, no explanation of pool directory layout or output sheets, and no guide for extending importers/exporters.

Bringing documentation up to the standard of a maintained scientific Python package makes the tool usable by researchers and easy for contributors to extend.

## Acceptance criteria

- [x] Concise, task-oriented `README.md` covering pools, classification invariants, installation, quickstart, CLI flags, legacy YAML compatibility, and `.xlsx` outputs.
- [x] Developer guide (`docs/extending.md`) documenting custom `VariantImporter` and `ResultExporter` plugins (direct injection and `importlib.metadata.entry_points`) and VCF provenance.
- [x] Filter YAML reference (`docs/filters.md`) documenting every operator, boolean combinator (`include`, `exclude`, `and`, `or`, `not`), validation, and per-rule attrition audits.
- [x] Structured provenance logging verified in CLI and library runs.
- [x] `CHANGELOG.md` summarizing Phase 1 modernization milestones and explicitly noting behavioral bug fixes (`GVI-003`–`GVI-008`) for users migrating from the published Python 3.6 version.
- [x] `AGENTS.md` updated to reflect the completed Phase 1 module and docs layout.

## Validation and delivery

- Verify all documented CLI commands and example YAML snippets execute cleanly against committed fixtures.
- Check all relative Markdown links and run `git diff --check`.
- Land as focused commit(s) referencing `GVI-015`.
