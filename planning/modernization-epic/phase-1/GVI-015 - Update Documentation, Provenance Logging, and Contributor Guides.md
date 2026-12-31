# GVI-015: Update Documentation, Provenance Logging, and Contributor Guides

- **Status:** Backlog
- **Phase:** Phase 1 (Core Modernization)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-013](GVI-013%20-%20Define%20Extensible%20Importer%20and%20Exporter%20Protocols%20and%20Harden%20Built-ins.md), [GVI-014](GVI-014%20-%20Build%20Modern%20CLI%20with%20Full%20Legacy%20YAML%20Compatibility.md)
- **Relates to:** [GVI-021](../phase-2/GVI-021%20-%20Implement%20Provenance-Preserving%20VCF%20Exporter.md), [GVI-023](../phase-2/GVI-023%20-%20Distribution%20Packaging%20and%20Standard%20Seq-Tools%20Pipeline%20Comparison.md)

## Motivation and expected outcome

The repository's `README.md` is 8 lines long and points to an external roadmap link, with no example `gene_variant_identifier.yaml`, no explanation of pool directory layout or output sheets, and no guide for extending importers/exporters.

Bringing documentation up to the standard of a maintained scientific Python package makes the tool usable by researchers and easy for contributors to extend.

## Acceptance criteria

- [ ] Concise, task-oriented `README.md` covering:
  - What Gene Variant Identifier does and how pools, background mutations, positional candidates (`within pool`), and gene candidates (`across all pools`) are defined.
  - Installation (`uv` / `pip`, optional extras, platform note on `pysam`).
  - Quickstart with an example directory tree, example filter YAML, and CLI examples (both modern flags and legacy `gene_variant_identifier.yaml` compatibility).
  - Description of `.xlsx` output sheets, highlighting colors, and formats.
- [ ] Developer guide (`docs/extending.md` or equivalent) documenting how to implement and register custom `VariantImporter` and `ResultExporter` plugins (both via direct Python API and `importlib.metadata.entry_points`) with runnable examples tested in CI.
- [ ] Filter YAML reference documenting every operator, boolean combinator (`include`, `exclude`, `and`, `or`, `not`), and example filter recipes.
- [ ] Structured provenance logging (tool version, resolved config/filter summary, input file list, rule filter counts) documented and verified (plus optional sidecar provenance JSON flag if useful without altering legacy `.xlsx` sheets).
- [ ] `CHANGELOG.md` summarizing the modernization milestones and explicitly noting behavioral bug fixes (`GVI-003`–`GVI-008`) for users migrating from the published Python 3.6 version.
- [ ] `AGENTS.md` updated to remove any stale legacy references once Phase 1 completes.

## Validation and delivery

- Verify all documented CLI commands and example YAML snippets execute cleanly against committed fixtures.
- Check all relative Markdown links and run `git diff --check`.
- Land as focused commit(s) referencing `GVI-015`.
