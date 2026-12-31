# GVI-103: Visual Filter Rule Builder with Round-Trip YAML Sync and Live Attrition

- **Status:** Ready
- **Parent:** [GVI-100 - GUI-First Experience and macOS Easy-Install Epic](GVI-100%20-%20GUI-First%20Experience%20and%20macOS%20Easy-Install%20Epic.md)
- **Blocked by:** [GVI-102](GVI-102%20-%20Pool%20Ingestion,%20Auto-Detection,%20and%20OPFS%20Workspace%20Persistence.md)
- **Relates to:** `GVI-203`

## Motivation and expected outcome

Hand-editing nested YAML boolean filter trees (`include`/`exclude`, `and`/`or`/`not`, column keys, operators) is error-prone for non-programmers. Conversely, power users still want to copy, paste, import, and export standard `gene_variant_identifier.yaml` files for reproducibility in publications.

This ticket provides a visual Filter Rule Builder kept in live bidirectional sync with a validated YAML editor, plus a visual per-rule attrition funnel showing how many variants each rule retains or drops.

## Acceptance criteria

- [ ] Visual rule list supporting:
  - Add, edit, reorder (up/down), duplicate, temporarily disable, and delete named rules.
  - Mode toggle (`Include` / `Exclude`), combinator groups (`AND` / `OR` / `NOT`), column picker populated with human-readable titles and canonical column keys (`columns.ts`), operator picker (`eq`, `ne`, `gt`, `lt`, `ge`, `le`, `startswith`, `endswith`, `matches`, `expr`), and typed value input.
  - One-click preset recipes (e.g., "Quality >= 30", "Coverage > 5", "Exclude Synonymous", "High/Moderate Impact Only").
- [ ] Bidirectional **Visual ↔ YAML** toggle/split view:
  - Edits in the visual builder immediately regenerate clean YAML.
  - Edits in the YAML tab validate live via Zod/schema validator with exact rule name and field error messages, and sync back into the visual builder when valid.
  - One-click "Import YAML" and "Download YAML" (both modern filter-only YAML and legacy full `gene_variant_identifier.yaml` format).
- [ ] **Output column selector** embedded cleanly in configuration: multi-select chips/checkboxes with search, drag/reorder, and sensible default presets ("Standard SnpEff", "Standard VCF", "All Columns").
- [ ] **Live attrition funnel:** After an analysis run, displays `input_rows → rule 1 (dropped N) → rule 2 (dropped M) → surviving rows` per pool/total using `applyWithAudit`.

## Validation and delivery

- Unit tests verifying Visual → YAML → Visual round-trip fidelity across nested `and`/`or`/`not`, `exclude`, and `expr` rules, plus invalid YAML error diagnostics.
