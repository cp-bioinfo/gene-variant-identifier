# GVI-305: Enforce Highlight Precedence via stop_if_true in XlsxExporter

- **Status:** Done
- **Parent:** [GVI-300](./GVI-300%20-%20Algorithmic%20Correctness%20and%20Audit%20Hardening%20Epic.md)
- **Relates to:** `src/gvi/exporters/xlsx_exporter/__init__.py`

## Motivation and expected outcome

GVI documents row highlight precedence as **Background (gray `#808080`) > Positional Candidate (yellow `#FFFA91`) > Gene Candidate (green `#A9E894`)**. `XlsxExporter.highlight` emits conditional-formatting rules in that order without setting `stop_if_true=True`, allowing spreadsheet engines to apply or overwrite formatting with later rules when multiple flags are `> 0` on the same row.

Setting `"stop_if_true": True` enforces deterministic first-match precedence across Excel and LibreOffice.

## Acceptance criteria

- [x] `XlsxExporter.highlight` sets `"stop_if_true": True` on each conditional-formatting rule.
- [x] Unit tests inspect the exported `.xlsx` via `openpyxl` and confirm every conditional-formatting rule carries `stopIfTrue == True` in Gray, Yellow, Green order.

## Validation and delivery

- Covered by `tests/test_audit_bugfixes.py`.
- Land on local stacked branch `fix/audit-findings` referencing `GVI-305`.
