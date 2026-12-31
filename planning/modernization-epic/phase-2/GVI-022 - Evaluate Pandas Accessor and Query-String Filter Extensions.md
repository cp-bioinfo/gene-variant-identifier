# GVI-022: Evaluate Pandas Accessor, Query-String Filters, and Standalone Extraction

- **Status:** Backlog
- **Phase:** Phase 2 (UX, VCF Export & Ecosystem)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-012](../phase-1/GVI-012%20-%20Harden%20Declarative%20Filter%20Engine%20with%20Typed%20Validation%20and%20Diagnostics.md)

## Motivation and expected outcome

The original roadmap noted two ergonomics/ecosystem ideas for the declarative pandas filter component:

1. Registering a custom pandas DataFrame accessor (per `pd.api.extensions.register_dataframe_accessor`, referenced via `bpw1621.com/archive/extending-pandas/`).
2. Supporting `pd.query`-compatible filter expressions alongside structured YAML rules.
3. Potentially publishing the declarative filter engine as a standalone PyPI package if it offers clear standalone value (e.g., Pydantic-validated YAML rule AST + per-rule drop audit + safe non-`eval` execution).

Keeping these in Phase 2 lets Phase 1 deliver a rock-solid, domain-free `filters/` module first, then evaluate whether the added API surface and packaging split are justified by concrete use cases.

## Acceptance criteria

- [ ] Short design review documenting:
  - Whether an optional pandas DataFrame accessor (opt-in import, never mandatory) improves ergonomics over `filter_tree.apply(df)` without polluting global pandas state unexpectedly.
  - Whether an optional `expr:` rule node backed by pandas `df.query(..., engine="python")` (or a safe restricted AST subset) covers the `pd.query` use case without maintaining a full custom expression parser.
  - Whether extracting `filters/` into a `uv` workspace member or separate PyPI package is justified by external demand or reuse.
- [ ] For each capability approved in the review, implement with full typing, documentation, and boundary tests; close unapproved items explicitly as **Won't Do** with brief rationale.

## Validation and delivery

- If implemented, unit tests verify accessor registration/isolation, expression rule safety and error diagnostics, and (if extracted) independent wheel build and test execution.
- Land as focused commit(s) referencing `GVI-022`.
