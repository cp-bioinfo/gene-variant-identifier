"""Characterization tests for BooleanFilterTree."""

import unittest

import pandas as pd

from gvi.filters import BooleanFilterTree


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
        with self.assertRaisesRegex(Exception, "Only include and exclude"):
            BooleanFilterTree([{"name": "bad_top", "filter": {"column": "cov", "gt": 1}}])

        with self.assertRaisesRegex(Exception, "Unknown rule"):
            BooleanFilterTree([{"name": "bad_op", "include": {"column": "cov", "approx": 1}}])

        tree = BooleanFilterTree([{"name": "missing_col", "include": {"column": "nope", "eq": 1}}])
        with self.assertRaises(Exception) as ctx:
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


if __name__ == "__main__":
    unittest.main()
