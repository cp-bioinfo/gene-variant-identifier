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

        # cand_gene is across ALL pools: AT1G00001 has 3 samples across pool_1 & pool_2 -> 2
        self.assertEqual(list(df[c.cand_gene]), [2, 2, 2, 0])

        # AT1G00001 has 2 Hom + 1 Het -> 2/3; AT2G00002 has 0 Hom + 1 Het -> 0.0
        self.assertAlmostEqual(df.loc[0, c.cand_gene_hom_ratio], 2.0 / 3.0, places=6)
        self.assertAlmostEqual(df.loc[3, c.cand_gene_hom_ratio], 0.0, places=6)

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
            "Candidate - (Positional) a b_c_d",
        )

    def test_xlsx_exporter_structure_and_legacy_bug_baseline_gvi_004(self):
        """Characterizes XlsxExporter output including OBSERVED LEGACY BASELINE (GVI-004).

        When fixing GVI-004, update autofilter expectation from 'A1:G2' to 'A1:G3'
        and column_formats expectation to preserve '0%' on Gene Hit Homozygosity.
        """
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
        with tempfile.TemporaryDirectory() as tmp:
            exporter = XlsxExporter(os.path.join(tmp, "report"))
            outfile = exporter.export({"Candidate: Gene": df})
            snap = snapshot_workbook(outfile)

        self.assertEqual(snap["sheet_names"], ["Candidate - Gene"])
        sheet = snap["sheets"][0]
        self.assertEqual(
            sheet["rows"][0],
            [
                "Chromo",
                "Position",
                "Gene_ID",
                "Background",
                "Candidate: Positional",
                "Candidate: Gene",
                "Gene Hit Homozygosity",
            ],
        )
        self.assertEqual(sheet["freeze_panes"], "A2")
        self.assertEqual(len(sheet["conditional_formatting"]), 3)

        # OBSERVED LEGACY BASELINE (GVI-004):
        # 1) 2 data rows occupy Excel rows 2..3, but autofilter stops at row 2 (A1:G2).
        self.assertEqual(sheet["autofilter_ref"], "A1:G2")
        # 2) Trailing set_column(i, i, 15) loop clobbers the '0%' num_format on column G.
        self.assertEqual(sheet["column_formats"], {})


if __name__ == "__main__":
    unittest.main()
