"""Characterization tests for BooleanFilterTree."""

import ast
import os
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from gvi.filters import (
    BooleanFilterTree,
    FilterConfigError,
    FilterEvaluationError,
)


def _sample_df():
    return pd.DataFrame(
        {
            "qual": [10.0, 30.0, 50.0, 80.0],
            "cov": [3, 6, 20, 40],
            "effect": [
                "SYNONYMOUS_CODING",
                "NON_SYNONYMOUS_CODING",
                "STOP_GAINED",
                "SPLICE_SITE_ACCEPTOR",
            ],
            "gene_id": ["AT1G00001", "AT1G00002", "AT2G00003", "ATMG00004"],
        }
    )


class TestBooleanFilterTreeCharacterization(unittest.TestCase):
    def test_leaf_numeric_operators_include_and_exclude(self):
        cases = [
            ("eq", "cov", 20, [20], [3, 6, 40]),
            ("ne", "cov", 20, [3, 6, 40], [20]),
            ("gt", "cov", 6, [20, 40], [3, 6]),
            ("ge", "cov", 6, [6, 20, 40], [3]),
            ("lt", "qual", 50.0, [3, 6], [20, 40]),
            ("le", "qual", 50.0, [3, 6, 20], [40]),
        ]
        for op, col, val, inc_covs, exc_covs in cases:
            with self.subTest(op=op, mode="include"):
                tree = BooleanFilterTree(
                    [{"name": "inc_" + op, "include": {"column": col, op: val}}]
                )
                out = tree.apply(_sample_df())
                self.assertEqual(list(out["cov"]), inc_covs)

            with self.subTest(op=op, mode="exclude"):
                tree = BooleanFilterTree(
                    [{"name": "exc_" + op, "exclude": {"column": col, op: val}}]
                )
                out = tree.apply(_sample_df())
                self.assertEqual(list(out["cov"]), exc_covs)

    def test_leaf_string_operators_include_and_exclude(self):
        cases = [
            (
                "startswith",
                "gene_id",
                "AT1G",
                ["AT1G00001", "AT1G00002"],
                ["AT2G00003", "ATMG00004"],
            ),
            (
                "endswith",
                "effect",
                "CODING",
                ["AT1G00001", "AT1G00002"],
                ["AT2G00003", "ATMG00004"],
            ),
            (
                "matches",
                "gene_id",
                r"^AT[12]G\d{5}$",
                ["AT1G00001", "AT1G00002", "AT2G00003"],
                ["ATMG00004"],
            ),
        ]
        for op, col, val, inc_genes, exc_genes in cases:
            with self.subTest(op=op, mode="include"):
                tree = BooleanFilterTree(
                    [{"name": "inc_" + op, "include": {"column": col, op: val}}]
                )
                out = tree.apply(_sample_df())
                self.assertEqual(list(out["gene_id"]), inc_genes)

            with self.subTest(op=op, mode="exclude"):
                tree = BooleanFilterTree(
                    [{"name": "exc_" + op, "exclude": {"column": col, op: val}}]
                )
                out = tree.apply(_sample_df())
                self.assertEqual(list(out["gene_id"]), exc_genes)

    def test_compound_and_or_under_include(self):
        tree = BooleanFilterTree(
            [
                {
                    "name": "compound_include",
                    "include": {
                        "and": [
                            {"column": "qual", "ge": 30.0},
                            {
                                "or": [
                                    {"column": "effect", "eq": "STOP_GAINED"},
                                    {"column": "cov", "ge": 40},
                                ]
                            },
                        ]
                    },
                }
            ]
        )
        out = tree.apply(_sample_df())
        self.assertEqual(list(out["gene_id"]), ["AT2G00003", "ATMG00004"])

    def test_single_element_and_or_groups(self):
        tree = BooleanFilterTree(
            [
                {"name": "single_or", "include": {"or": [{"column": "cov", "gt": 10}]}},
                {"name": "single_and", "include": {"and": [{"column": "qual", "lt": 60.0}]}},
            ]
        )
        out = tree.apply(_sample_df())
        self.assertEqual(list(out["gene_id"]), ["AT2G00003"])

    def test_empty_and_none_dataframes(self):
        tree = BooleanFilterTree([{"name": "min_cov", "include": {"column": "cov", "gt": 100}}])
        self.assertIsNone(tree.apply(None))
        empty = _sample_df().iloc[0:0]
        self.assertTrue(tree.apply(empty).empty)
        # Rule that removes all rows returns empty DataFrame when inplace=False
        filtered = tree.apply(_sample_df(), inplace=False)
        self.assertTrue(filtered.empty)

    def test_error_conditions(self):
        with self.assertRaisesRegex(FilterConfigError, "bad_top"):
            BooleanFilterTree([{"name": "bad_top", "filter": {"column": "cov", "gt": 1}}])

        with self.assertRaisesRegex(FilterConfigError, "Only include and exclude"):
            BooleanFilterTree([{"name": "missing_mode"}])

        with self.assertRaisesRegex(FilterConfigError, "bad_op"):
            BooleanFilterTree([{"name": "bad_op", "include": {"column": "cov", "approx": 1}}])

        with self.assertRaisesRegex(FilterConfigError, "Invalid regex"):
            BooleanFilterTree(
                [{"name": "bad_regex", "include": {"column": "gene_id", "matches": "[unclosed"}}]
            )

        with self.assertRaisesRegex(FilterConfigError, "at least one child rule"):
            BooleanFilterTree([{"name": "empty_or", "include": {"or": []}}])

        tree = BooleanFilterTree([{"name": "missing_col", "include": {"column": "nope", "eq": 1}}])
        with self.assertRaises(FilterEvaluationError) as ctx:
            tree.apply(_sample_df())
        self.assertIn("missing_col", str(ctx.exception))

    def test_exclude_compound_de_morgan_and_not_operator(self):
        """GVI-003: exclude negates compound and/or trees properly and `not` works at any depth."""
        # exclude (cov == 3 OR cov == 6) => keep [20, 40]
        tree_exc_or = BooleanFilterTree(
            [
                {
                    "name": "exclude_or",
                    "exclude": {
                        "or": [
                            {"column": "cov", "eq": 3},
                            {"column": "cov", "eq": 6},
                        ]
                    },
                }
            ]
        )
        self.assertEqual(list(tree_exc_or.apply(_sample_df())["cov"]), [20, 40])

        # exclude (qual >= 30 AND cov <= 20) => excludes rows with cov 6 and 20, keeps [3, 40]
        tree_exc_and = BooleanFilterTree(
            [
                {
                    "name": "exclude_and",
                    "exclude": {
                        "and": [
                            {"column": "qual", "ge": 30.0},
                            {"column": "cov", "le": 20},
                        ]
                    },
                }
            ]
        )
        self.assertEqual(list(tree_exc_and.apply(_sample_df())["cov"]), [3, 40])

        # Nested include with `not` and double negation (exclude + not)
        tree_not = BooleanFilterTree(
            [
                {
                    "name": "include_not",
                    "include": {
                        "and": [
                            {"column": "qual", "ge": 30.0},
                            {"not": {"column": "effect", "endswith": "CODING"}},
                        ]
                    },
                }
            ]
        )
        self.assertEqual(list(tree_not.apply(_sample_df())["cov"]), [20, 40])

        tree_double_neg = BooleanFilterTree(
            [
                {
                    "name": "exclude_not",
                    "exclude": {"not": {"column": "cov", "eq": 20}},
                }
            ]
        )
        self.assertEqual(list(tree_double_neg.apply(_sample_df())["cov"]), [20])

    def test_apply_with_audit_and_missing_values(self):
        """GVI-012: Per-rule audit counts and safe NA handling without astype crashes."""
        df = pd.DataFrame(
            {
                "qual": [10.0, None, 50.0, 80.0],
                "effect": ["SYNONYMOUS_CODING", None, "STOP_GAINED", "NON_SYNONYMOUS_CODING"],
                "gene_id": pd.Categorical(["AT1G00001", "AT1G00002", "AT2G00003", "AT3G00004"]),
            }
        )
        tree = BooleanFilterTree(
            [
                {"name": "min_qual", "include": {"column": "qual", "ge": 30.0}},
                {"name": "drop_syn", "exclude": {"column": "effect", "startswith": "SYN"}},
            ]
        )
        result = tree.apply_with_audit(df)
        self.assertEqual(result.input_rows, 4)
        self.assertEqual(result.output_rows, 2)
        self.assertEqual(list(result.dataframe["gene_id"]), ["AT2G00003", "AT3G00004"])
        self.assertEqual(len(result.audits), 2)
        self.assertEqual(
            (
                result.audits[0].name,
                result.audits[0].before,
                result.audits[0].after,
                result.audits[0].dropped,
            ),
            ("min_qual", 4, 2, 2),
        )
        self.assertEqual(
            (
                result.audits[1].name,
                result.audits[1].before,
                result.audits[1].after,
                result.audits[1].dropped,
            ),
            ("drop_syn", 2, 2, 0),
        )

        # String exclude on missing value keeps the NA row rather than crashing on <NA> mask
        na_str_tree = BooleanFilterTree(
            [{"name": "drop_syn", "exclude": {"column": "effect", "startswith": "SYN"}}]
        )
        out_na = na_str_tree.apply(df)
        self.assertEqual(len(out_na), 3)

    def test_from_yaml_supports_list_and_legacy_mapping(self):
        with tempfile.TemporaryDirectory() as tmp:
            list_yaml = os.path.join(tmp, "filters_only.yaml")
            with open(list_yaml, "w", encoding="utf-8") as fh:
                fh.write("- name: high_cov\n  include:\n    column: cov\n    ge: 20\n")
            tree_list = BooleanFilterTree.from_yaml(list_yaml)
            self.assertEqual(list(tree_list.apply(_sample_df())["cov"]), [20, 40])

            legacy_yaml = os.path.join(tmp, "legacy.yaml")
            with open(legacy_yaml, "w", encoding="utf-8") as fh:
                fh.write(
                    "Filters:\n  - name: high_cov\n    include:\n      column: cov\n      ge: 20\n"
                )
            tree_legacy = BooleanFilterTree.from_yaml(legacy_yaml)
            self.assertEqual(list(tree_legacy.apply(_sample_df())["cov"]), [20, 40])

    def test_filters_package_has_no_domain_imports(self):
        """GVI-012: Filter subpackage stays domain-free so it can be extracted cleanly."""
        filters_dir = Path(__file__).resolve().parent.parent / "src" / "gvi" / "filters"
        for py_file in filters_dir.rglob("*.py"):
            tree = ast.parse(py_file.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        self.assertFalse(
                            alias.name.startswith("gvi.")
                            and not alias.name.startswith("gvi.filters"),
                            msg=f"Disallowed domain import {alias.name} in {py_file}",
                        )
                elif isinstance(node, ast.ImportFrom) and node.module:
                    self.assertFalse(
                        node.module.startswith("gvi.")
                        and not node.module.startswith("gvi.filters"),
                        msg=f"Disallowed domain import {node.module} in {py_file}",
                    )

    def test_expr_rules_and_safety_validation(self):
        """GVI-022: Safe query-string `expr` rules work in include/exclude and reject unsafe constructs."""
        tree = BooleanFilterTree(
            [
                {"name": "high_qual_cov", "include": {"expr": "qual >= 30.0 and cov > 5"}},
                {
                    "name": "drop_coding",
                    "exclude": {"expr": "effect.str.endswith('CODING')"},
                },
            ]
        )
        out = tree.apply(_sample_df())
        self.assertEqual(list(out["gene_id"]), ["AT2G00003", "ATMG00004"])

        missing_tree = BooleanFilterTree(
            [{"name": "bad_expr_col", "include": {"expr": "missing_col > 1"}}]
        )
        with self.assertRaises(FilterEvaluationError) as ctx:
            missing_tree.apply(_sample_df())
        self.assertIn("bad_expr_col", str(ctx.exception))

        for unsafe in (
            "cov > @threshold",
            "__import__('os').system('id')",
            "open('/etc/passwd')",
            "qual >= 30; cov > 5",
            "effect.to_csv('out.csv')",
        ):
            with self.subTest(expr=unsafe), self.assertRaises(FilterConfigError):
                BooleanFilterTree([{"name": "unsafe", "include": {"expr": unsafe}}])

    def test_opt_in_pandas_dataframe_accessor(self):
        """GVI-022: Importing gvi.filters.accessor registers df.gvi_filter cleanly."""
        import gvi.filters.accessor  # noqa: F401

        df = _sample_df()
        rules = [{"name": "min_cov", "include": {"column": "cov", "ge": 20}}]
        filtered = df.gvi_filter.apply(rules)
        self.assertEqual(list(filtered["cov"]), [20, 40])

        audit_res = df.gvi_filter.apply_with_audit(rules)
        self.assertEqual(audit_res.input_rows, 4)
        self.assertEqual(audit_res.output_rows, 2)
        self.assertEqual(audit_res.audits[0].dropped, 2)


if __name__ == "__main__":
    unittest.main()
