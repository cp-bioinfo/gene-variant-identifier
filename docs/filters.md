# Declarative Filter YAML Reference

`gvi.filters.BooleanFilterTree` validates and evaluates declarative YAML filter rules over pandas DataFrames. The `gvi.filters` subpackage has zero genomics/GVI domain imports and can be used independently on any DataFrame.

## Supported YAML formats

`BooleanFilterTree.from_yaml(path)` accepts either:

1. A **top-level list** of named rules (recommended for reusable filter files passed via `--filters`).
2. A **mapping containing a `Filters:` key** (combined `gene_variant_identifier.yaml` workspace config format).

## Rule structure

Each rule requires:

- `name`: human-readable rule label (used in diagnostics and error messages).
- Exactly one top-level mode: `include` (keep matching rows) or `exclude` (drop matching rows).

### Boolean combinators

Combinators can be nested to arbitrary depth:

- `and`: list of one or more child expressions (all must match).
- `or`: list of one or more child expressions (at least one must match).
- `not`: single child expression (logical negation).

### Leaf operators

Each leaf expression specifies `column` and exactly one operator:

| Operator | Semantics |
|---|---|
| `eq`, `ne` | Equality / inequality (coerced safely to the literal's type; missing values evaluate `False` for `eq`, `True` for `ne`). |
| `gt`, `lt`, `ge`, `le` | Numeric ordering comparison (`pd.to_numeric(..., errors="coerce")`; missing values evaluate `False`). |
| `startswith`, `endswith` | String prefix / suffix match (`na=False`). |
| `matches` | Regular expression match compiled at load time (`na=False`). Keep patterns linear-time when loading untrusted configs. |
| `expr` | Safe pandas query expression (e.g., `qual >= 30 and cov > 5` or `effect.str.endswith('CODING')`), AST-validated at load time to forbid `@` local escapes, dunders, and arbitrary calls. |

## Opt-in pandas DataFrame accessor

Importing `gvi.filters.accessor` explicitly registers `df.gvi_filter` without adding global pandas side effects to `import gvi`:

```python
import gvi.filters.accessor  # registers df.gvi_filter

filtered = df.gvi_filter.from_yaml("filters.yaml")
result = df.gvi_filter.apply_with_audit(rules)
```

## Programmatic usage & per-rule attrition audits

```python
from gvi.filters import BooleanFilterTree

tree = BooleanFilterTree.from_yaml("filters.yaml")
result = tree.apply_with_audit(df)

filtered_df = result.dataframe
for audit in result.audits:
    print(f"{audit.name}: {audit.before} -> {audit.after} (dropped {audit.dropped})")
```

Invalid rule structures or malformed regexes raise `gvi.filters.FilterConfigError` at load time before any data is processed. Missing columns raise `gvi.filters.FilterEvaluationError` naming both the rule and column.
