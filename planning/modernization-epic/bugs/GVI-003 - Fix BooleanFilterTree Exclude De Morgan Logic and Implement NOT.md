# GVI-003: Fix BooleanFilterTree Exclude De Morgan Logic and Implement NOT

- **Status:** Backlog
- **Phase:** Bugs (target: Phase 1, alongside or immediately before `GVI-012`)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-002](../phase-0/GVI-002%20-%20Capture%20Golden%20Baseline%20on%20Legacy%20Python%203.6%20Oracle.md)
- **Relates to:** [GVI-012](../phase-1/GVI-012%20-%20Harden%20Declarative%20Filter%20Engine%20with%20Typed%20Validation%20and%20Diagnostics.md)

## Motivation and expected outcome

In `lib/filters/boolean_filter_tree/__init__.py` (lines 130–141), `BooleanFilterTree._parse_rule(rule, invert=False)` handles `exclude` by passing `invert=True` to the top-level rule, but when that rule is an `or` or `and` group it neither propagates `invert` to child rules nor applies De Morgan's laws:

- `exclude: {or: [A, B]}` currently evaluates `A | B` instead of `~(A | B)` (equivalent to `~A & ~B`).
- `exclude: {and: [A, B]}` currently evaluates `A & B` instead of `~(A & B)` (equivalent to `~A | ~B`).
- The `NOT = 'not'` keyword is declared at line 8 but never parsed, raising `Unknown rule`.

Fixing boolean negation makes compound `exclude` rules and explicit `not` expressions evaluate truthfully.

## Acceptance criteria

- [ ] `exclude` correctly negates arbitrary nested `and`, `or`, `not`, and leaf predicates (evaluating `~predicate(df)` or equivalent De Morgan transformation consistently at every nesting depth).
- [ ] `not` is implemented as a valid unary boolean node in filter trees.
- [ ] Leaf operators and compound combinations have unit tests proving both sides of every boundary (`include` vs `exclude`, nested `and`/`or`/`not`, single-child groups, empty DataFrame).
- [ ] Release notes / changelog call out this behavioral fix explicitly in case any legacy YAML relied on an `exclude: {or: [...]}` or `exclude: {and: [...]}` rule.

## Validation and delivery

- Dedicated unit test suite covering truth tables for `include`/`exclude` with nested `and`/`or`/`not`.
- Land as a standalone commit referencing `GVI-003` with characterization baseline delta noted in the commit message.
