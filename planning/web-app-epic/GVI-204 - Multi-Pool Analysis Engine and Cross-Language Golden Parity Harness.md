# GVI-204: Multi-Pool Analysis Engine and Cross-Language Golden Parity Harness

- **Status:** Ready
- **Parent:** [GVI-200 - Public-Internet-Safe Local-First Web App Epic](GVI-200%20-%20Public-Internet-Safe%20Local-First%20Web%20App%20Epic.md)
- **Blocked by:** [GVI-202](GVI-202%20-%20Local%20TypeScript%20Variant%20Engine%20for%20SnpEff%20TXT,%20VCF,%20BGZF%20VCF.GZ,%20and%20Provenance.md), [GVI-203](GVI-203%20-%20Exact-Parity%20Filter%20Engine%20with%20AST%20Expr%20Evaluator%20and%20ReDoS%20Guardrails.md)
- **Blocks:** [GVI-205](GVI-205%20-%20Browser%20XLSX%20and%20Provenance-Preserving%20VCF%20Exporters.md), [GVI-206](GVI-206%20-%20Web%20Worker%20Isolation,%20Cancellation,%20and%20Memory%20Guardrails.md)

## Motivation and expected outcome

Published-research trust requires provable numerical and structural equivalence between the Python engine and the browser TypeScript engine. This ticket implements the multi-pool analysis engine (`analysis.ts`) and pins it directly against the repository's committed `tests/golden/*.json` snapshots captured from the legacy Python 3.6 oracle and verified on Python 3.14.

## Parity invariants

- `pool_dirs` and pool sheets sorted via natural sort (`pool_1`, `pool_2`, `pool_10`).
- `chromo` sorted **lexically** (matching pandas `union_categoricals(..., sort_categories=True)`), `pos` ascending numeric, `hh` descending lexical (`Hom` before `Het`).
- `background` = distinct pools minus one per `(chromo, pos)`.
- `cand_pos` = distinct samples minus one per `(pool, chromo, pos)` **within each pool**.
- `cand_gene` = distinct samples minus one per `gene_id` **across all pools**.
- `cand_gene_hom_ratio` = fraction of variant rows per `gene_id` equal to `hom_value` (column omitted if `hom_value` never appears in `hh`).
- Per-pool pivot counts occurrences per sample across all non-`(pool, sample)` columns; summary sheets exclude `background > 0`.

## Acceptance criteria

- [ ] Vitest golden parity suite reads `../tests/fixtures/` and `../tests/golden/` directly and asserts **exact equality** of pool order, sheet names, column titles, row order, and cell values for `snpeff_pools_details_true`, `snpeff_pools_details_false`, and `vcf_pools`.
- [ ] Unit tests verify `hom_value` absence, empty datasets, and non-Arabidopsis gene IDs.
