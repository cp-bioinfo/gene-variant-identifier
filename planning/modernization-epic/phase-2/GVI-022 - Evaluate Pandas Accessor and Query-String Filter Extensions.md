# GVI-022: Evaluate Pandas Accessor, Query-String Filters, and Standalone Extraction

- **Status:** Done
- **Phase:** Phase 2 (UX, VCF Export & Ecosystem)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-012](../phase-1/GVI-012%20-%20Harden%20Declarative%20Filter%20Engine%20with%20Typed%20Validation%20and%20Diagnostics.md)

## Motivation and expected outcome

The original roadmap noted two ergonomics/ecosystem ideas for the declarative pandas filter component:

1. Registering a custom pandas DataFrame accessor (per `pd.api.extensions.register_dataframe_accessor`, referenced via `bpw1621.com/archive/extending-pandas/`).
2. Supporting `pd.query`-compatible filter expressions alongside structured YAML rules.
3. Potentially publishing the declarative filter engine as a standalone PyPI package if it offers clear standalone value (e.g., Pydantic-validated YAML rule AST + per-rule drop audit + safe non-`eval` execution).

Keeping these in Phase 2 lets Phase 1 deliver a rock-solid, domain-free `filters/` module first, then evaluate whether the added API surface and packaging split are justified by concrete use cases.

## Design review verdict

1. **Opt-in pandas accessor (`Approved & Implemented`):** Implemented in `src/gvi/filters/accessor.py` (`import gvi.filters.accessor` registers `df.gvi_filter.apply`, `apply_with_audit`, and `from_yaml`) with zero side effects on normal `import gvi`.
2. **Query-string filter rules (`Approved & Implemented`):** Implemented `expr:` leaf node backed by `df.eval(..., engine="python")` with an AST whitelist that blocks `@` local-variable escapes, dunder access, and arbitrary Python calls.
3. **Standalone PyPI extraction (`Deferred / Won't Split Yet`):** `src/gvi/filters/` has zero GVI domain imports (enforced by automated AST test in `tests/test_filters_characterization.py`), keeping future extraction mechanical without paying multi-package versioning and CI overhead before an external caller exists.

## Acceptance criteria

- [x] Short design review documenting accessor isolation, `expr:` safety, and standalone extraction verdict.
- [x] Approved capabilities (`expr:` rule node + opt-in `df.gvi_filter` accessor) implemented with full typing, docs (`docs/filters.md`), and boundary/security tests; standalone package split explicitly deferred with rationale.

## Validation and delivery

- If implemented, unit tests verify accessor registration/isolation, expression rule safety and error diagnostics, and (if extracted) independent wheel build and test execution.
- Land as focused commit(s) referencing `GVI-022`.
