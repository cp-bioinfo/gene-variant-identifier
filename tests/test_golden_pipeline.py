"""End-to-end characterization tests against Python 3.6 / pandas 0.23 golden baselines."""

import json
import os
import tempfile
import unittest

from gvi import GeneVariantIdentifier
from tests.oracle_capture import GOLDEN_DIR, run_scenario


def _load_golden(name):
    path = os.path.join(GOLDEN_DIR, name + ".json")
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


class TestGoldenPipelineCharacterization(unittest.TestCase):
    maxDiff = None

    def _assert_matches_golden(self, golden_name, fixture_name, overrides=None):
        expected = _load_golden(golden_name)
        actual = run_scenario(fixture_name, overrides)

        self.assertEqual(actual["pool_dirs"], expected["pool_dirs"])
        self.assertEqual(actual["loaded"], expected["loaded"])
        self.assertEqual(actual["pivot_order"], expected["pivot_order"])
        for sheet_key in expected["pivot_order"]:
            self.assertEqual(
                actual["pivots"][sheet_key],
                expected["pivots"][sheet_key],
                msg="Mismatch in pivot DataFrame: " + sheet_key,
            )
        self.assertEqual(actual["workbook"], expected["workbook"])

    def test_snpeff_pools_details_true_matches_golden(self):
        self._assert_matches_golden("snpeff_pools_details_true", "snpeff_pools")

    def test_snpeff_pools_details_false_matches_golden(self):
        self._assert_matches_golden(
            "snpeff_pools_details_false",
            "snpeff_pools",
            {"Flagged Genes Details": False},
        )

    def test_vcf_pools_matches_golden(self):
        self._assert_matches_golden("vcf_pools", "vcf_pools")

    def test_snpeff_domain_invariants_explicit(self):
        actual = run_scenario("snpeff_pools")
        # Natural sort: pool_1, pool_2, pool_10 (not lexicographic pool_1, pool_10, pool_2)
        self.assertEqual(actual["pool_dirs"], ["pool_1", "pool_2", "pool_10"])

        # Candidate Functional Sibling/Clone is strictly within-pool and excludes background
        cand_pos_rows = actual["pivots"]["Candidate Functional Sibling/Clone"]["rows"]
        cand_pos_cols = actual["pivots"]["Candidate Functional Sibling/Clone"]["columns"]
        gene_idx = cand_pos_cols.index("gene_id")
        bg_idx = cand_pos_cols.index("background")
        pos_cnt_idx = cand_pos_cols.index("cand_pos")
        self.assertEqual({r[gene_idx] for r in cand_pos_rows}, {"AT1G00002"})
        self.assertTrue(all(r[bg_idx] == 0 and r[pos_cnt_idx] == 1 for r in cand_pos_rows))

        # Candidate Enriched Allele counts unique samples across ALL pools (AT2G00010 appears in 3 pools -> count 2)
        cand_gene_rows = actual["pivots"]["Candidate Enriched Allele"]["rows"]
        cand_gene_cols = actual["pivots"]["Candidate Enriched Allele"]["columns"]
        cg_gene_idx = cand_gene_cols.index("gene_id")
        cg_cnt_idx = cand_gene_cols.index("cand_gene")
        cg_hom_idx = cand_gene_cols.index("cand_gene_hom_ratio")
        at2_rows = [r for r in cand_gene_rows if r[cg_gene_idx] == "AT2G00010"]
        self.assertEqual(len(at2_rows), 3)
        self.assertTrue(all(r[cg_cnt_idx] == 2 for r in at2_rows))
        self.assertTrue(all(abs(r[cg_hom_idx] - (2.0 / 3.0)) < 1e-6 for r in at2_rows))

        # Background mutation on flagged gene AT3G12345 (pos 4500) is excluded from Flagged Gene summary
        flagged_rows = actual["pivots"]["Flagged Gene"]["rows"]
        flagged_cols = actual["pivots"]["Flagged Gene"]["columns"]
        fl_pos_idx = flagged_cols.index("pos")
        fl_bg_idx = flagged_cols.index("background")
        self.assertNotIn(4500, [r[fl_pos_idx] for r in flagged_rows])
        self.assertTrue(all(r[fl_bg_idx] == 0 for r in flagged_rows))

    def test_constructor_validation_errors(self):
        with self.assertRaises(RuntimeError):
            GeneVariantIdentifier("")

        with tempfile.TemporaryDirectory() as tmp:
            # Directory with no pool subdirectories
            with self.assertRaises(RuntimeError):
                GeneVariantIdentifier(tmp)

            # Pool subdirectory present, but invalid column in Select Columns
            os.mkdir(os.path.join(tmp, "pool_1"))
            cfg_path = os.path.join(tmp, "gene_variant_identifier.yaml")
            with open(cfg_path, "w", encoding="utf-8") as fh:
                fh.write("Filters: []\nSelect Columns:\n  - not_a_real_column\n")
            with self.assertRaises(RuntimeError):
                GeneVariantIdentifier(tmp)


if __name__ == "__main__":
    unittest.main()
