# GVI-012: Harden Declarative Filter Engine with Typed Validation and Diagnostics

- **Status:** Backlog
- **Phase:** Phase 1 (Core Modernization)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-003](../bugs/GVI-003%20-%20Fix%20BooleanFilterTree%20Exclude%20De%20Morgan%20Logic%20and%20Implement%20NOT.md), [GVI-011](GVI-011%20-%20Upgrade%20Core%20Runtime%20to%20Python%203.12-3.14,%20Pandas%202.3-3.0,%20and%20NumPy%202.md)
- **Blocks:** [GVI-014](GVI-014%20-%20Build%20Modern%20CLI%20with%20Full%20Legacy%20YAML%20Compatibility.md)
- **Relates to:** [GVI-022](../phase-2/GVI-022%20-%20Evaluate%20Pandas%20Accessor%20and%20Query-String%20Filter%20Extensions.md)

## Motivation and expected outcome

`BooleanFilterTree` currently parses untyped dictionaries with `functools.partial`, raises raw `KeyError`/`Exception` messages on malformed configs, casts columns blindly with `df[column].astype(type(value))`, and comments out rule-by-rule row-count diagnostics.

Hardening the filter engine into a clean, domain-agnostic subpackage (`filters/`) with typed schema validation, pure functional evaluation, clear error messages, and optional per-rule audit counts improves both GVI reliability and potential future reuse outside GVI.

## Acceptance criteria

- [ ] Filter module has **zero imports** from GVI genomics/column modules so it remains cleanly decoupled and extractable if ever published independently.
- [ ] Typed rule AST and YAML loader (e.g., Pydantic v2 models or typed dataclasses) validating all legacy rule schemas (`name`, `include`, `exclude`, `and`, `or`, `not`, `column`, `eq`, `ne`, `gt`, `lt`, `ge`, `le`, `startswith`, `endswith`, `matches`) and rejecting invalid rules at load time with actionable error messages (including rule name and field path).
- [ ] Pure functional `apply(df) -> pd.DataFrame` (no `inplace=True` mutation) compatible with pandas 3.0 Copy-on-Write and `str`/categorical/numeric dtypes, handling missing values (`NaN`/`pd.NA`) predictably without unsafe blanket `.astype(type(value))` crashes.
- [ ] Structured per-rule filter audit/stats helper (e.g., returning rows before/after per named rule) logged at `INFO`/`DEBUG` level and available programmatically for provenance reporting.
- [ ] Regex patterns used in `matches` are validated at compile time (and linear-time behavior / ReDoS awareness documented for untrusted configs).
- [ ] Full legacy `Filters:` YAML format from published research loads and evaluates seamlessly.

## Validation and delivery

- Comprehensive table-driven unit tests covering every operator, dtype (int, float, string, category, missing values), nested boolean combinations, malformed YAML diagnostics, and rule audit statistics.
- Land as focused commit(s) referencing `GVI-012`.

## Anti-Goals

- Custom `pd.query` string parser and pandas `register_dataframe_accessor` sugar are intentionally deferred to `GVI-022` so Phase 1 stays focused.
