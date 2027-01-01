"""Characterization tests for analysis helpers and XlsxExporter."""

import os
import tempfile
import unittest

import pandas as pd

from gvi import GeneVariantIdentifier
from gvi import columns as c
from gvi.exporters import XlsxExporter
from tests.workbook_snapshot import snapshot_workbook


def _analysis_df():
    df = pd.DataFrame(
        {
            c.pool: ["pool_1", "pool_1", "pool_2", "pool_2"],
            c.sample: ["s1", "s2", "s3", "s4"],
            c.chromo: ["chr1", "chr1", "chr1", "chr2"],
            c.pos: [100, 100, 100, 200],
            c.gene_id: ["AT1G00001", "AT1G00001", "AT1G00001", "AT2G00002"],
            c.hh: ["Hom", "Het", "Hom", "Het"],
        }
    )
    for col in [c.pool, c.sample, c.chromo, c.hh]:
        df[col] = df[col].astype("category")
    return df


class TestAnalysisAndExportCharacterization(unittest.TestCase):
    def test_hit_column_scoping_invariants(self):
        df = _analysis_df()
        df = GeneVariantIdentifier.add_background_mutations(df)
        df = GeneVariantIdentifier.add_candidate_pos_mutations(df)
        df = GeneVariantIdentifier.add_candidate_gene_mutations(df)
        df = GeneVariantIdentifier.add_candidate_gene_hh_ratios(df)

        # chr1:100 appears in pool_1 and pool_2 -> background = 1; chr2:200 only pool_2 -> background = 0
        self.assertEqual(list(df[c.background]), [1, 1, 1, 0])

        # cand_pos is within each pool: pool_1 has 2 samples at chr1:100 (1); pool_2 has 1 sample at chr1:100 (0)
        self.assertEqual(list(df[c.cand_pos]), [1, 1, 0, 0])

        # GVI-302: background rows (chr1:100) are excluded from cand_gene and cand_gene_hom_ratio.
        # Only chr2:200 (Het) is non-background, so cand_gene is 0 everywhere and hom_value ('Hom') is absent.
        self.assertEqual(list(df[c.cand_gene]), [0, 0, 0, 0])
        self.assertNotIn(c.cand_gene_hom_ratio, df.columns)

    def test_hh_ratios_when_hom_absent_or_empty(self):
        df = _analysis_df()
        empty = df.iloc[0:0]
        self.assertTrue(GeneVariantIdentifier.add_candidate_gene_hh_ratios(empty).empty)

        het_only = df[df[c.hh] == "Het"].copy()
        het_only[c.hh] = het_only[c.hh].cat.remove_unused_categories()
        result = GeneVariantIdentifier.add_candidate_gene_hh_ratios(het_only)
        # When 'Hom' is not present in categories, ratio column is not added.
        self.assertNotIn(c.cand_gene_hom_ratio, result.columns)

    def test_hh_ratios_handles_unused_categories_and_string_dtype(self):
        """GVI-007: Unobserved hh categories and non-categorical hh dtypes do not crash."""
        df = _analysis_df()
        df[c.hh] = pd.Categorical(df[c.hh], categories=["Het", "Hom", "UnusedCat"])
        with_unused = GeneVariantIdentifier.add_candidate_gene_hh_ratios(df)
        self.assertAlmostEqual(with_unused.loc[0, c.cand_gene_hom_ratio], 2.0 / 3.0, places=6)

        df_str = _analysis_df()
        df_str[c.hh] = df_str[c.hh].astype(str)
        with_str = GeneVariantIdentifier.add_candidate_gene_hh_ratios(df_str)
        self.assertAlmostEqual(with_str.loc[0, c.cand_gene_hom_ratio], 2.0 / 3.0, places=6)

        # Unused 'Hom' category when all observed rows are 'Het' should not add ratio column
        het_unused_hom = _analysis_df()
        het_unused_hom = het_unused_hom[het_unused_hom[c.hh] == "Het"].copy()
        het_unused_hom[c.hh] = pd.Categorical(het_unused_hom[c.hh], categories=["Het", "Hom"])
        res = GeneVariantIdentifier.add_candidate_gene_hh_ratios(het_unused_hom)
        self.assertNotIn(c.cand_gene_hom_ratio, res.columns)

    def test_xlsx_exporter_clean_sheet_name(self):
        self.assertEqual(
            XlsxExporter.clean_sheet_name("Candidate: [Positional] *a?b/c\\d   "),
            "Candidate - (Positional) a b_c_",
        )
        self.assertLessEqual(
            len(XlsxExporter.clean_sheet_name("a" * 50)),
            31,
        )

    def test_xlsx_exporter_structure_and_gvi_004_fixes(self):
        """GVI-004: Verifies autofilter bounds, preserved 0% format, 31-char dedup, and missing highlight columns."""
        df = pd.DataFrame(
            {
                c.chromo: ["chr1", "chr2"],
                c.pos: [100, 200],
                c.gene_id: ["AT1G00001", "AT2G00002"],
                c.background: [1, 0],
                c.cand_pos: [0, 1],
                c.cand_gene: [0, 2],
                c.cand_gene_hom_ratio: [1.0, 0.5],
            }
        )
        subset_df = pd.DataFrame({c.chromo: ["chr1"], c.pos: [100]})
        empty_df = df.iloc[0:0]
        long_a = "very_long_pool_name_exceeding_31_chars_alpha"
        long_b = "very_long_pool_name_exceeding_31_chars_beta"

        with tempfile.TemporaryDirectory() as tmp:
            exporter = XlsxExporter(os.path.join(tmp, "report"))
            outfile = exporter.export(
                {
                    "Candidate Enriched Allele": df,
                    "Candidate Functional Sibling/Clone": subset_df,
                    long_a: subset_df,
                    long_b: empty_df,
                }
            )
            snap = snapshot_workbook(outfile)

        self.assertEqual(len(snap["sheet_names"]), 4)
        self.assertEqual(snap["sheet_names"][0], "Candidate Enriched Allele")
        self.assertEqual(snap["sheet_names"][1], "Cand. Functional Sibling_Clone")
        self.assertTrue(all(len(name) <= 31 for name in snap["sheet_names"]))
        self.assertEqual(len(set(snap["sheet_names"])), 4)

        sheet = snap["sheets"][0]
        self.assertEqual(
            sheet["rows"][0],
            [
                "Chromo",
                "Position",
                "Gene_ID",
                "Background",
                "Candidate Functional Sibling/Clone",
                "Candidate Enriched Allele",
                "Gene Hit Homozygosity",
            ],
        )
        self.assertEqual(sheet["freeze_panes"], "A2")
        self.assertEqual(len(sheet["conditional_formatting"]), 3)
        # 2 data rows occupy Excel rows 2..3, so autofilter covers A1:G3.
        self.assertEqual(sheet["autofilter_ref"], "A1:G3")
        # Column G ('Gene Hit Homozygosity') retains its '0%' number format.
        self.assertEqual(sheet["column_formats"], {"G": "0%"})

        # Subset DataFrame without highlight columns and empty DataFrame export cleanly.
        self.assertEqual(snap["sheets"][2]["conditional_formatting"], [])
        self.assertIsNone(snap["sheets"][3]["autofilter_ref"])
        self.assertEqual(snap["sheets"][3]["conditional_formatting"], [])

    def test_analyse_variants_row_order_is_invariant_to_input_order(self):
        """Cross-OS determinism: shuffled input row order yields identical sorted sheets."""
        from gvi.analysis import analyse_variants

        rows = [
            {
                c.chromo: "chr1",
                c.pos: 1000,
                c.ref: "C",
                c.change: "T",
                c.hh: "Hom",
                c.gene_id: "AT1G00001",
                c.effect: "STOP_GAINED",
                c.pool: "Pool B",
                c.sample: "LC23",
            },
            {
                c.chromo: "chr1",
                c.pos: 1000,
                c.ref: "C",
                c.change: "T",
                c.hh: "Hom",
                c.gene_id: "AT1G00001",
                c.effect: "STOP_GAINED",
                c.pool: "Pool B",
                c.sample: "LC21",
            },
            {
                c.chromo: "chr1",
                c.pos: 1000,
                c.ref: "C",
                c.change: "T",
                c.hh: "Hom",
                c.gene_id: "AT1G00001",
                c.effect: "STOP_GAINED",
                c.pool: "Pool A",
                c.sample: "LC10",
            },
        ]
        res_a = analyse_variants(pd.DataFrame(rows))
        res_b = analyse_variants(pd.DataFrame(list(reversed(rows))))
        self.assertEqual(list(res_a.keys()), list(res_b.keys()))
        for sheet in res_a:
            pd.testing.assert_frame_equal(res_a[sheet], res_b[sheet])
        # Verify deterministic (pool ASC, sample ASC) tie-break order on Background
        bg = res_a[c.COLUMNS[c.background].title]
        self.assertEqual(
            list(zip(bg[c.pool], bg[c.sample], strict=True)),
            [("Pool A", "LC10"), ("Pool B", "LC21"), ("Pool B", "LC23")],
        )


if __name__ == "__main__":
    unittest.main()
