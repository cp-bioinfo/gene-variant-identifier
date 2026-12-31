# GVI-004: Fix XlsxExporter Autofilter Off-by-One and Sheet Name Truncation

- **Status:** Done
- **Phase:** Bugs (target: Phase 1)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-002](../phase-0/GVI-002%20-%20Capture%20Golden%20Baseline%20on%20Legacy%20Python%203.6%20Oracle.md)
- **Relates to:** [GVI-013](../phase-1/GVI-013%20-%20Define%20Extensible%20Importer%20and%20Exporter%20Protocols%20and%20Harden%20Built-ins.md)

## Motivation and expected outcome

Three concrete defects exist in `lib/exporters/xlsx_exporter/__init__.py`:

1. **Autofilter off-by-one (line 85):** `sheet.autofilter(0, 0, af_row - 1, af_col - 1)` sets the last row to `af_row - 1`. Because row `0` is the header and data occupies rows `1..af_row`, the final data row is excluded from Excel's autofilter range (contrast with `highlight` at line 100, which correctly uses `af_row`).
2. **Excel 31-character sheet name limit (lines 88–90):** `clean_sheet_name` replaces illegal characters but never enforces Excel's 31-character maximum or deduplicates colliding truncated names, causing `xlsxwriter` errors on long pool directory names.
3. **Unguarded highlight lookup (line 101):** `highlight` calls `df.columns.get_loc(col)` without checking whether `col` exists in `df.columns`, failing if a custom or subset DataFrame omits one of the highlight columns.
4. **Column width loop clobbers column number formats (lines 74–81):** `format_column` sets `num_format: '0%'` on `Gene Hit Homozygosity` via `sheet.set_column(f'{col}:{col}', None, _format)`, and the subsequent loop `sheet.set_column(i, i, 15)` overwrites every column's format back to `None` (`General`).

## Acceptance criteria

- [x] `sheet.autofilter(0, 0, af_row, af_col - 1)` covers the header plus all `af_row` data rows.
- [x] `clean_sheet_name` enforces Excel's 31-character limit and `unique_sheet_name` deterministically disambiguates colliding names within a workbook.
- [x] `highlight` skips columns absent from `df.columns` cleanly (and handles empty DataFrames with `af_row == 0` without emitting invalid `A2:..` ranges).
- [x] Column widths and per-column number formats (such as `0%` on `Gene Hit Homozygosity`) are applied together without overwriting each other.
- [x] Unit tests inspect generated `.xlsx` files via `openpyxl` to verify autofilter bounds, truncated/deduplicated sheet names, preserved `0%` column number format, conditional formats, and empty-sheet handling.

## Validation and delivery

- Run targeted `XlsxExporter` tests reading back the written workbook; verify autofilter range includes row `af_row + 1` (1-indexed Excel coordinates).
- Land as a standalone commit referencing `GVI-004`.
