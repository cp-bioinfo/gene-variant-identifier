"""Opt-in pandas DataFrame accessor for BooleanFilterTree (`df.gvi_filter`).

Import this module explicitly to register the `gvi_filter` DataFrame accessor
without introducing global pandas side effects on normal `import gvi`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pandas as pd

from gvi.filters.boolean_filter_tree import BooleanFilterTree, FilterResult

ACCESSOR_NAME = "gvi_filter"


class GviFilterAccessor:
    """DataFrame accessor delegating to `BooleanFilterTree`."""

    def __init__(self, pandas_obj: pd.DataFrame) -> None:
        self._obj = pandas_obj

    @staticmethod
    def _as_tree(
        rules_or_tree: BooleanFilterTree | Sequence[Mapping[str, Any]],
    ) -> BooleanFilterTree:
        if isinstance(rules_or_tree, BooleanFilterTree):
            return rules_or_tree
        return BooleanFilterTree(rules_or_tree)

    def apply(
        self,
        rules_or_tree: BooleanFilterTree | Sequence[Mapping[str, Any]],
    ) -> pd.DataFrame:
        tree = self._as_tree(rules_or_tree)
        filtered = tree.apply(self._obj)
        assert filtered is not None
        return filtered

    def apply_with_audit(
        self,
        rules_or_tree: BooleanFilterTree | Sequence[Mapping[str, Any]],
    ) -> FilterResult:
        tree = self._as_tree(rules_or_tree)
        return tree.apply_with_audit(self._obj)

    def from_yaml(self, path: str | Path, key: str = "Filters") -> pd.DataFrame:
        tree = BooleanFilterTree.from_yaml(path, key=key)
        filtered = tree.apply(self._obj)
        assert filtered is not None
        return filtered


def register_accessor() -> None:
    """Register `df.gvi_filter` on `pandas.DataFrame` (idempotent)."""
    if not hasattr(pd.DataFrame, ACCESSOR_NAME):
        pd.api.extensions.register_dataframe_accessor(ACCESSOR_NAME)(GviFilterAccessor)


register_accessor()
