# GVI-203: Exact-Parity Filter Engine with AST Expr Evaluator and ReDoS Guardrails

- **Status:** Ready
- **Parent:** [GVI-200 - Public-Internet-Safe Local-First Web App Epic](GVI-200%20-%20Public-Internet-Safe%20Local-First%20Web%20App%20Epic.md)
- **Blocks:** [GVI-204](GVI-204%20-%20Multi-Pool%20Analysis%20Engine%20and%20Cross-Language%20Golden%20Parity%20Harness.md)
- **Relates to:** [GVI-103](../gui-first-epic/GVI-103%20-%20Visual%20Filter%20Rule%20Builder%20with%20Round-Trip%20YAML%20Sync%20and%20Live%20Attrition.md)

## Motivation and expected outcome

Deliver a domain-free TypeScript `BooleanFilterTree` that loads legacy `gene_variant_identifier.yaml` and standalone filter YAML files, validates schemas with `zod`, evaluates every operator with identical semantics to Python `gvi.filters`, and safely parses `expr:` strings without `eval()` or `new Function()`.

## Acceptance criteria

- [ ] Zod schema validation for `include`, `exclude`, `and`, `or`, `not`, `column` + (`eq`, `ne`, `gt`, `lt`, `ge`, `le`, `startswith`, `endswith`, `matches`), and `expr`.
- [ ] Exact Python parity on missing values (`null`/`undefined`/`NaN` map to `false` before negation, so `ne` and `exclude` retain missing rows) and anchored `matches` (`^(?:...)`).
- [ ] Hand-written recursive-descent / Pratt AST parser & evaluator for `expr:` supporting `and`/`or`/`not`, comparisons, `in`/`not in`, numeric arithmetic, and allowlisted string/null methods (`.str.startswith`, `.str.endswith`, `.str.contains`, `.str.match`, `.str.lower`, `.str.upper`, `.str.strip`, `.isin`, `.isna`, `.notna`) with zero `eval()`/`new Function()`.
- [ ] ReDoS guardrails: reject overly long regexes (>256 chars) and nested catastrophic-quantifier patterns at validation time.
- [ ] `applyWithAudit(rows)` returns exact per-rule `before`, `after`, and `dropped` counts for live GUI attrition visualization.

## Validation and delivery

- Comprehensive Vitest truth-table suite covering every operator, compound De Morgan negation, missing values, `expr:` valid/unsafe inputs, ReDoS rejection, and audit counts.
