# GVI-011: Upgrade Core Runtime to Python 3.12–3.14, Pandas 2.3–3.0, and NumPy 2

- **Status:** Done
- **Phase:** Phase 1 (Core Modernization)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-002](../phase-0/GVI-002%20-%20Capture%20Golden%20Baseline%20on%20Legacy%20Python%203.6%20Oracle.md), [GVI-006](../bugs/GVI-006%20-%20Fix%20Unsigned%20Integer%20Sentinel%20Overflow%20Under%20NumPy%202.md), [GVI-007](../bugs/GVI-007%20-%20Fix%20Candidate%20Gene%20HH%20Ratio%20Unobserved%20Category%20Handling.md), [GVI-008](../bugs/GVI-008%20-%20Fix%20File%20Handle%20Leaks%20and%20Python%203.12%20Syntax%20Warnings.md), [GVI-010](GVI-010%20-%20Adopt%20Modern%20Python%20Packaging,%20src%20Layout,%20uv,%20and%20CI.md)
- **Blocks:** [GVI-012](GVI-012%20-%20Harden%20Declarative%20Filter%20Engine%20with%20Typed%20Validation%20and%20Diagnostics.md), [GVI-013](GVI-013%20-%20Define%20Extensible%20Importer%20and%20Exporter%20Protocols%20and%20Harden%20Built-ins.md), [GVI-014](GVI-014%20-%20Build%20Modern%20CLI%20with%20Full%20Legacy%20YAML%20Compatibility.md)

## Motivation and expected outcome

The codebase was written against Python 3.6, pandas 0.23.4, NumPy 1.15.1, pysam 0.15.0, and xlrd 1.1.0. Multiple APIs used across `lib/` were removed across pandas 1.x–3.0, NumPy 2.0, and `xlrd` 2.0.

This ticket migrates the full pipeline onto modern Python (3.12–3.14), NumPy 2.x, pandas 2.3 (with pandas 3.0 preview flags) → pandas 3.0+, `pysam` 0.24+, `openpyxl`, `xlsxwriter` 3.x, `PyYAML` 6.x, and `natsort` 8.x—while passing every golden baseline test from `GVI-002`.

## Required migrations

- **`lib/utils.py`:** Replace `df1.append(df2)` (removed in pandas 2.0), `Index | Index` set union, and `set_categories(..., inplace=True)` with list collection + single `pd.concat` and `pandas.api.types.union_categoricals`. Verify whether `reset_categorical_index` (workaround for pandas #19136) can be removed cleanly in favor of `reset_index()`.
- **`lib/exporters/xlsx_exporter/`:** Replace removed `writer.save()` / `writer.close()` with `with pd.ExcelWriter(outfile, engine="xlsxwriter") as writer:`.
- **`lib/importers/flagged_genes_importer/`:** Replace removed `xls.parse(sheet_name, parse_cols=0)` with `usecols=[0]` and explicit `openpyxl` engine for `.xlsx` (falling back to optional `xlrd` only for legacy `.xls`). Clean up `fillna(False)` downcasting warnings.
- **`lib/gene_variant_identifier.py`:** Pass `observed=True` explicitly on `groupby` and `pivot_table` calls (matching pandas 3.0 default); remove no-op `ThreadPoolExecutor(max_workers=1)` scaffolding (keep deterministic ordering); replace `contexttimer` + `print` with `time.perf_counter()` + stdlib `logging`.
- **Copy-on-Write & `str` dtype readiness:** Replace `inplace=True` mutation in `BooleanFilterTree.apply` with pure functional DataFrame returns; verify `dtype='object'` vs pandas 3.0 dedicated `str` dtype behavior across all importers and analysis steps.
- **Stage the pandas jump cleanly:** First validate green on pandas 2.3 with `pd.options.future.infer_string = True` and `pd.options.mode.copy_on_write = True`, then upgrade to pandas 3.0+.

## Acceptance criteria

- [x] Entire characterization suite from `GVI-002` passes on Python 3.14 with pandas 3.1+, NumPy 2.6+, and `pysam` 0.24+ (CI matrix covers Python 3.12, 3.13, and 3.14).
- [x] Zero pandas `FutureWarning`/`DeprecationWarning` emissions during test execution.
- [x] `contexttimer` and all unused legacy dependencies are removed from runtime dependencies.
- [x] Confirmed domain invariants (`background`, `cand_pos` per pool, `cand_gene` across all pools, `cand_gene_hom_ratio`, natural-sorted pool sheets) match the golden baseline exactly.

## Validation and delivery

- Run full `pytest` suite with `-W error::FutureWarning -W error::DeprecationWarning` (scoped to project code) across Python 3.12–3.14.
- Compare generated `.xlsx` workbooks cell-for-cell against `GVI-002` golden baselines.
- Land as clean, bisect-friendly commit(s) referencing `GVI-011`.
