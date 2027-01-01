# GVI-306: Align BooleanFilterTree ne Operator with Three-Valued NA Semantics

- **Status:** Done
- **Parent:** [GVI-300](./GVI-300%20-%20Algorithmic%20Correctness%20and%20Audit%20Hardening%20Epic.md)
- **Relates to:** `src/gvi/filters/boolean_filter_tree/__init__.py`

## Motivation and expected outcome

In `BooleanFilterTree._compile_expr`, the `ne` operator evaluated `~_bool_mask(coerced == val, df.index)`, where missing values (`NA`/`NaN`/`None`) were filled with `False` before negation. As a result, missing rows unexpectedly *passed* `include: {ne: x}` rules, contradicting SQL three-valued logic and every other comparison operator (`eq`, `gt`, `lt`, `ge`, `le`, `startswith`, `endswith`, `matches`) where missing values evaluate to `False`.

Evaluating `ne` as `_bool_mask(coerced.notna() & (coerced != val), df.index)` ensures consistent NA handling across numeric, string, boolean, and categorical columns.

## Acceptance criteria

- [x] `spec.ne` evaluates `_bool_mask(coerced.notna() & (coerced != val), df.index)` so missing values return `False` for `include: {ne: ...}`.
- [x] `exclude: {eq: ...}` continues to retain missing-value rows (negation of `eq` matching).
- [x] Unit tests verify `ne` excludes `NaN`/`None`/`<NA>` across float, int, string, and categorical dtypes.

## Validation and delivery

- Covered by `tests/test_audit_bugfixes.py`.
- Land on local stacked branch `fix/audit-findings` referencing `GVI-306`.
