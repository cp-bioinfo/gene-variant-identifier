# GVI-401: Port Audit Correctness Fixes to Local-First Web Engine

- **Status:** In Progress
- **Parent:** [GVI-400](./GVI-400%20-%20Modernization%20Feedback%20and%20v0.3.0%20Release%20Epic.md)
- **Relates to:** [GVI-300](../correctness-epic/GVI-300%20-%20Algorithmic%20Correctness%20and%20Audit%20Hardening%20Epic.md)

## Motivation and expected outcome

The seven correctness fixes (`GVI-301`–`GVI-307`) are implemented in `src/gvi/` but have not yet been ported to `web/src/engine/`. Porting all seven keeps the browser PWA and offline macOS app in exact cell-for-cell parity with the Python CLI and library.

## Acceptance criteria

- `web/src/engine/analysis.ts`:
  - Canonicalizes IUPAC heterozygous SNV codes (`G→R` ⇒ `A`, `C→Y` ⇒ `T`, etc.) and keys `background` on `(chromo, pos, canon_ref, canon_alt)` and `cand_pos` on `(pool, chromo, pos, canon_ref, canon_alt)` (`GVI-301`).
  - Excludes `background > 0` rows when computing `cand_gene` and `cand_gene_hom_ratio`, setting `cand_gene = 0` on background rows (`GVI-302`).
  - Preserves rows with missing/null categorical index values in pool pivots (`GVI-307`).
- `web/src/engine/vcfParser.ts`:
  - Derives per-sample `Hom`/`Het` zygosity from `FORMAT/GT` (supporting `/` and `|`, skipping `0/0`, non-carriers, and multi-sample `./.`, with `INFO/HOM` fallback) (`GVI-303`).
  - Selects the highest-impact `EFF`/`ANN` annotation (`HIGH > MODERATE > LOW > MODIFIER`) per `ALT` allele (`GVI-304`).
- `web/src/engine/xlsxExporter.ts`:
  - Sets `stopIfTrue: true` on conditional formatting rules so highlight precedence holds in Excel/LibreOffice (`GVI-305`).
- `web/src/engine/filterTree.ts`:
  - Aligns `ne` with three-valued NA semantics so missing values do not pass `ne` predicates (`GVI-306`).
- Regression suite in `web/src/engine/__tests__/auditBugfixes.test.ts` covers all seven fixes.

## Validation and delivery

- `cd web && npm run typecheck && npm test`.
