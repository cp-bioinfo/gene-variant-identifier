# GVI-307: Preserve Rows with Missing Categorical Index Values in Pool Pivot Tables

- **Status:** Done
- **Parent:** [GVI-300](./GVI-300%20-%20Algorithmic%20Correctness%20and%20Audit%20Hardening%20Epic.md)
- **Relates to:** `src/gvi/analysis.py`, `src/gvi/columns.py`

## Motivation and expected outcome

`pivot_pool` relied on `DataFrame.pivot_table(index=idx, columns=[c.sample], aggfunc=agg, fill_value=0, observed=True)`. By default, `pivot_table` drops any row containing `NaN`/`None` in an index column, which silently removes variants missing a `CATEGORY` column (such as `hh`) or carrying `NaN` in `cand_gene_hom_ratio` (such as background-only genes under [GVI-302](./GVI-302%20-%20Exclude%20Background%20Variants%20from%20Candidate%20Gene%20Counts%20and%20Homozygosity%20Ratios.md)).

Replacing `pivot_table` with `groupby([*idx, c.sample], observed=True, dropna=False).size().unstack(c.sample, fill_value=0)` preserves every variant row regardless of missing index values while producing identical per-sample count columns and deterministic sorting.

## Acceptance criteria

- [x] `pivot_pool` preserves rows containing `NaN`/`None` in `CATEGORY` index columns and numeric index columns (including `cand_gene_hom_ratio`).
- [x] Empty input DataFrames are handled cleanly without error, unused `sample` categories are pruned on a working copy, and `columns.name` is cleared.
- [x] Unit tests verify zero row loss for missing `hh` and `NaN` `cand_gene_hom_ratio` rows.

## Validation and delivery

- Covered by `tests/test_audit_bugfixes.py`.
- Land on local stacked branch `fix/audit-findings` referencing `GVI-307`.
