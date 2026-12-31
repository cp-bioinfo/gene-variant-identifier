"""Domain-free declarative boolean filter engine for pandas DataFrames."""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd
import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

logger = logging.getLogger(__name__)

INCLUDE = "include"
EXCLUDE = "exclude"
NOT = "not"
AND = "and"
OR = "or"
EQ = "eq"
NE = "ne"
GT = "gt"
LT = "lt"
GE = "ge"
LE = "le"
MATCHES = "matches"
STARTSWITH = "startswith"
ENDSWITH = "endswith"
COLUMN = "column"
NAME = "name"

_LEAF_OPERATORS = (EQ, NE, GT, LT, GE, LE, STARTSWITH, ENDSWITH, MATCHES)
_COMPOUND_OPERATORS = (AND, OR, NOT)

Predicate = Callable[[pd.DataFrame], pd.Series]


class FilterConfigError(ValueError):
    """Raised when a declarative filter rule configuration is invalid."""


class FilterEvaluationError(KeyError):
    """Raised when a filter rule references a column absent from the DataFrame."""


@dataclass(frozen=True)
class RuleAudit:
    name: str
    before: int
    after: int

    @property
    def dropped(self) -> int:
        return self.before - self.after


@dataclass(frozen=True)
class FilterResult:
    dataframe: pd.DataFrame
    input_rows: int
    output_rows: int
    audits: tuple[RuleAudit, ...]


class _ExprSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    and_rules: list[_ExprSpec] | None = Field(default=None, alias="and")
    or_rules: list[_ExprSpec] | None = Field(default=None, alias="or")
    not_rule: _ExprSpec | None = Field(default=None, alias="not")

    column: str | None = Field(default=None)
    eq: Any = Field(default=None)
    ne: Any = Field(default=None)
    gt: Any = Field(default=None)
    lt: Any = Field(default=None)
    ge: Any = Field(default=None)
    le: Any = Field(default=None)
    startswith: str | None = Field(default=None)
    endswith: str | None = Field(default=None)
    matches: str | None = Field(default=None)

    @model_validator(mode="after")
    def _validate_structure(self) -> _ExprSpec:
        present_compound = [
            key
            for key, val in (
                (AND, self.and_rules),
                (OR, self.or_rules),
                (NOT, self.not_rule),
            )
            if val is not None
        ]
        present_leaf = [op for op in _LEAF_OPERATORS if getattr(self, op) is not None]

        if present_compound:
            if len(present_compound) > 1 or self.column is not None or present_leaf:
                raise ValueError(
                    "Compound rule cannot combine multiple boolean operators or leaf predicates."
                )
            if self.and_rules is not None and len(self.and_rules) == 0:
                raise ValueError("'and' requires at least one child rule.")
            if self.or_rules is not None and len(self.or_rules) == 0:
                raise ValueError("'or' requires at least one child rule.")
            return self

        if self.column is None:
            raise ValueError("Leaf rule must specify 'column' and one comparison operator.")
        if len(present_leaf) != 1:
            raise ValueError(
                f"Leaf rule for column {self.column!r} must specify exactly one operator "
                f"from {_LEAF_OPERATORS}; got {present_leaf!r}."
            )
        if self.matches is not None:
            try:
                re.compile(self.matches)
            except re.error as exc:
                raise ValueError(f"Invalid regex in 'matches': {exc}") from exc
        return self


class _RuleSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    include: _ExprSpec | None = None
    exclude: _ExprSpec | None = None

    @model_validator(mode="after")
    def _validate_mode(self) -> _RuleSpec:
        if (self.include is None) == (self.exclude is None):
            raise ValueError(f"Only {INCLUDE} and {EXCLUDE} allowed as top-level rules.")
        return self


def _coerce_series_for_value(series: pd.Series, value: Any) -> pd.Series:
    if isinstance(value, bool):
        return series.astype("boolean")
    if isinstance(value, (int, float)):
        return pd.to_numeric(series, errors="coerce")
    if isinstance(value, str):
        return series.astype("string")
    return series.astype(type(value))


def _bool_mask(result: pd.Series, index: pd.Index) -> pd.Series:
    return result.fillna(False).astype(bool).reindex(index, fill_value=False)


def _compile_expr(spec: _ExprSpec) -> Predicate:
    if spec.not_rule is not None:
        inner = _compile_expr(spec.not_rule)
        return lambda df: ~inner(df)

    if spec.or_rules is not None:
        children = [_compile_expr(child) for child in spec.or_rules]

        def _eval_or(df: pd.DataFrame) -> pd.Series:
            mask = children[0](df)
            for child in children[1:]:
                mask = mask | child(df)
            return mask

        return _eval_or

    if spec.and_rules is not None:
        children = [_compile_expr(child) for child in spec.and_rules]

        def _eval_and(df: pd.DataFrame) -> pd.Series:
            mask = children[0](df)
            for child in children[1:]:
                mask = mask & child(df)
            return mask

        return _eval_and

    col = spec.column
    assert col is not None

    if spec.eq is not None:
        val = spec.eq
        return lambda df: _bool_mask(_coerce_series_for_value(df[col], val) == val, df.index)
    if spec.ne is not None:
        val = spec.ne
        return lambda df: ~_bool_mask(_coerce_series_for_value(df[col], val) == val, df.index)
    if spec.gt is not None:
        val = spec.gt
        return lambda df: _bool_mask(_coerce_series_for_value(df[col], val) > val, df.index)
    if spec.lt is not None:
        val = spec.lt
        return lambda df: _bool_mask(_coerce_series_for_value(df[col], val) < val, df.index)
    if spec.ge is not None:
        val = spec.ge
        return lambda df: _bool_mask(_coerce_series_for_value(df[col], val) >= val, df.index)
    if spec.le is not None:
        val = spec.le
        return lambda df: _bool_mask(_coerce_series_for_value(df[col], val) <= val, df.index)
    if spec.startswith is not None:
        prefix = spec.startswith
        return lambda df: _bool_mask(
            df[col].astype("string").str.startswith(prefix, na=False), df.index
        )
    if spec.endswith is not None:
        suffix = spec.endswith
        return lambda df: _bool_mask(
            df[col].astype("string").str.endswith(suffix, na=False), df.index
        )
    if spec.matches is not None:
        pattern = re.compile(spec.matches)
        return lambda df: _bool_mask(
            df[col].astype("string").str.match(pattern, na=False), df.index
        )
    raise FilterConfigError(f"Unknown rule for column {col!r}")


@dataclass(frozen=True)
class _CompiledRule:
    name: str
    predicate: Predicate

    def __call__(self, df: pd.DataFrame) -> pd.Series:
        return self.predicate(df)


class BooleanFilterTree:
    """Validated declarative boolean filter tree for pandas DataFrames."""

    def __init__(self, config: Sequence[Mapping[str, Any]] | None) -> None:
        raw_rules = list(config) if config is not None else []
        self.rules: list[_CompiledRule] = [
            self._compile_rule(idx, rule) for idx, rule in enumerate(raw_rules)
        ]

    @classmethod
    def from_yaml(cls, path: str | Path, key: str = "Filters") -> BooleanFilterTree:
        """Load filter rules from a YAML file (either a top-level list or under `Filters:`)."""
        file_path = Path(path)
        with file_path.open("r", encoding="utf-8") as fh:
            loaded = yaml.safe_load(fh)
        if loaded is None:
            return cls([])
        if isinstance(loaded, list):
            return cls(loaded)
        if isinstance(loaded, Mapping):
            rules = loaded.get(key)
            if rules is None:
                return cls([])
            if not isinstance(rules, list):
                raise FilterConfigError(f"Expected list under {key!r} in {file_path}")
            return cls(rules)
        raise FilterConfigError(
            f"Unsupported filter YAML root type {type(loaded).__name__} in {file_path}"
        )

    @staticmethod
    def _compile_rule(index: int, raw: Mapping[str, Any]) -> _CompiledRule:
        rule_label = raw.get(NAME, f"#{index}") if isinstance(raw, Mapping) else f"#{index}"
        try:
            spec = _RuleSpec.model_validate(raw)
        except ValidationError as exc:
            raise FilterConfigError(f"Invalid filter rule {rule_label!r}: {exc}") from exc

        if spec.include is not None:
            predicate = _compile_expr(spec.include)
        else:
            assert spec.exclude is not None
            inner = _compile_expr(spec.exclude)

            def _negated(df: pd.DataFrame) -> pd.Series:
                return ~inner(df)

            predicate = _negated

        return _CompiledRule(name=spec.name, predicate=predicate)

    def apply_with_audit(self, df: pd.DataFrame) -> FilterResult:
        """Apply all rules functionally and return the filtered frame with per-rule counts."""
        input_rows = len(df)
        current = df.copy()
        audits: list[RuleAudit] = []

        for rule in self.rules:
            before = len(current)
            if before == 0:
                audits.append(RuleAudit(name=rule.name, before=0, after=0))
                continue
            try:
                mask = rule(current)
            except KeyError as ke:
                missing_col = ke.args[0] if ke.args else str(ke)
                raise FilterEvaluationError(
                    f"Column in rule '{rule.name}' not found in dataframe: {missing_col}"
                ) from ke
            current = current.loc[mask].copy()
            after = len(current)
            audits.append(RuleAudit(name=rule.name, before=before, after=after))
            logger.debug("Filter rule '%s': %d -> %d rows", rule.name, before, after)

        return FilterResult(
            dataframe=current,
            input_rows=input_rows,
            output_rows=len(current),
            audits=tuple(audits),
        )

    def apply(self, df: pd.DataFrame | None, inplace: bool = False) -> pd.DataFrame | None:
        """Apply all filter rules to `df`.

        Prefer the default functional mode (`inplace=False`). `inplace=True` is retained
        only for legacy callers.
        """
        if df is None or not len(df):
            return df

        if not inplace:
            return self.apply_with_audit(df).dataframe

        for rule in self.rules:
            try:
                mask = rule(df)
                df.drop(df[~mask].index, inplace=True)
            except KeyError as ke:
                missing_col = ke.args[0] if ke.args else str(ke)
                raise FilterEvaluationError(
                    f"Column in rule '{rule.name}' not found in dataframe: {missing_col}"
                ) from ke
            if not len(df):
                return None
        return None
