# GVI-302: Exclude Background Variants from Candidate Gene Counts and Homozygosity Ratios

- **Status:** Done
- **Parent:** [GVI-300](./GVI-300%20-%20Algorithmic%20Correctness%20and%20Audit%20Hardening%20Epic.md)
- **Relates to:** `src/gvi/analysis.py`

## Motivation and expected outcome

`add_candidate_gene_mutations` and `add_candidate_gene_hh_ratios` ran on all filtered rows prior to `background == 0` masking on summary sheets. A gene carrying a parental/background variant in one pool and a novel variant in another pool therefore received an inflated `cand_gene` count and shifted `cand_gene_hom_ratio`, even though background rows are hidden on the `Candidate: Gene` summary sheet.

When the `background` column is present, both metrics should be computed strictly over non-background rows (`background == 0`). Background rows receive `cand_gene = 0` and background-only genes receive `NaN` for `cand_gene_hom_ratio` (preserving non-background ratios without rendering misleading `-100%` sentinels).

## Acceptance criteria

- [x] `add_candidate_gene_mutations(df)` computes distinct samples minus one per `gene_id` strictly over rows with `background == 0` when `c.background` is present, assigning `0` (`int64`) to `background > 0` rows and background-only genes.
- [x] `add_candidate_gene_hh_ratios(df, hom_value=...)` computes per-gene homozygosity proportions strictly over rows with `background == 0` when `c.background` is present, leaving background-only genes as `NaN`.
- [x] Calling either helper without a `background` column preserves direct all-row computation.
- [x] Unit tests verify a gene with one background hit and one novel hit gets `cand_gene == 0` and a ratio computed solely from the novel hit.

## Validation and delivery

- Covered by `tests/test_audit_bugfixes.py`.
- Land on local stacked branch `fix/audit-findings` referencing `GVI-302`.
