# GVI-007: Fix Candidate Gene HH Ratio Unobserved Category Handling

- **Status:** Done
- **Phase:** Bugs (target: Phase 1, paired with `GVI-011`)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-002](../phase-0/GVI-002%20-%20Capture%20Golden%20Baseline%20on%20Legacy%20Python%203.6%20Oracle.md)
- **Blocks:** [GVI-011](../phase-1/GVI-011%20-%20Upgrade%20Core%20Runtime%20to%20Python%203.12-3.14,%20Pandas%202.3-3.0,%20and%20NumPy%202.md)

## Motivation and expected outcome

In `lib/gene_variant_identifier.py`:

1. `add_candidate_gene_hh_ratios` (lines 215–238) inspects `list(df.dtypes[c.hh].categories)`, pivots on `columns=[c.hh]`, and then sums `df_hh[(c.sample, h)]` for every `h in hh_values`. Under pandas 3.0, `pivot_table` defaults to `observed=True`, so any unused category in `hh` raises `KeyError` (and if `c.hh` is not a `CategoricalDtype`, `.categories` raises `AttributeError`).
2. Line 192 filters flagged genes with `(full_df[c.flagged_gene] > 0)` even though `flagged_gene` is populated as boolean `True`/`False` by `FlaggedGenesImporter` and `add_flagged_genes`, creating fragile boolean/integer type coupling.

## Acceptance criteria

- [x] `add_candidate_gene_hh_ratios` computes the homozygous ratio safely whether `c.hh` is categorical or string dtype, whether `observed=True` or `False`, and when datasets contain only `Hom`, only `Het`, mixed values, or unused categories.
- [x] Flagged-gene summary filtering uses explicit boolean semantics (`full_df[c.flagged_gene].astype(bool)`) without relying on `bool > 0` coercion.
- [x] Unit tests cover all-`Hom`, all-`Het`, mixed `Hom`/`Het`, unused `hh` categories, string `hh` dtype, empty DataFrames, and flagged-gene filtering.

## Validation and delivery

- Run analysis unit tests across pandas 2.3 and pandas 3.0 with `observed=True` and Copy-on-Write enabled.
- Land as a standalone commit referencing `GVI-007`.
