# GVI-006: Fix Unsigned Integer Sentinel Overflow Under NumPy 2

- **Status:** Backlog
- **Phase:** Bugs (target: Phase 1, paired with `GVI-011`)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-002](../phase-0/GVI-002%20-%20Capture%20Golden%20Baseline%20on%20Legacy%20Python%203.6%20Oracle.md)
- **Blocks:** [GVI-011](../phase-1/GVI-011%20-%20Upgrade%20Core%20Runtime%20to%20Python%203.12-3.14,%20Pandas%202.3-3.0,%20and%20NumPy%202.md)

## Motivation and expected outcome

In `lib/columns.py` (line 51), `UINT64_DEFAULT = -1` is configured as the `na_fill` sentinel for columns typed `uint64` (`pos`, `cov`, `exon_rank`, `codon_num`, `background`, `cand_pos`, `cand_gene`, `flagged_gene`).

Under NumPy 1.15, mixing `-1` with `uint64` silently upcast or wrapped depending on the operation. Under **NumPy 2.0 (NEP 50)**, weak scalar promotion attempts to fit `-1` directly into `uint64` and raises `OverflowError: Python integer -1 out of bounds for uint64`. Additionally, the original sentinel existed only because pandas 0.23 lacked `pivot_table(..., dropna=False)` and nullable integer dtypes (`Int64`/`UInt64`).

## Acceptance criteria

- [ ] Integer columns in `columns.py` use a NumPy 2.x-safe dtype and missing-value strategy (e.g., signed `int64` if preserving `-1` in exported Excel cells for published-output compatibility, or nullable `Int64`/`UInt64` with explicit export serialization).
- [ ] Exported `.xlsx` values match the golden baseline expectations captured in `GVI-002` (any deliberate change to missing-value cell representation is documented and explicitly approved).
- [ ] Unit tests verify missing integer values in both SnpEff TXT and VCF inputs round-trip through `load_dataframes`, `analyse`, `_pivot`, and `XlsxExporter` without `OverflowError` or silent wraparound to `18446744073709551615`.

## Validation and delivery

- Run characterization and integer-missing-value boundary tests under NumPy 2.x and pandas 2.3/3.0.
- Land as a standalone commit referencing `GVI-006`.
