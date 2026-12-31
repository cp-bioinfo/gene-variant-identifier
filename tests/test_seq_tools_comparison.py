"""Verify standard streaming seq-tools reference produces identical candidate sets to GVI."""

from __future__ import annotations

import importlib.util
import os
import unittest

from gvi import GeneVariantIdentifier
from gvi import columns as c
from tests.oracle_capture import FIXTURES_DIR, REPO_ROOT


def _load_comparison_module():
    path = os.path.join(REPO_ROOT, "examples", "seq_tools_comparison.py")
    spec = importlib.util.spec_from_file_location("seq_tools_comparison", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class TestSeqToolsComparison(unittest.TestCase):
    def test_streaming_reference_matches_gvi_candidate_sets(self):
        mod = _load_comparison_module()
        pool_root = os.path.join(FIXTURES_DIR, "vcf_pools")

        ref = mod.classify_vcf_pools_streaming(pool_root)

        gvi = GeneVariantIdentifier(pool_root)
        pivots = gvi.analyse(gvi.load_dataframes())

        def _extract_set(sheet_title: str) -> set[tuple[str, int, str]]:
            df = pivots[sheet_title]
            return {
                (str(row[c.chromo]), int(row[c.pos]), str(row[c.gene_id]))
                for row in df.to_dict(orient="records")
            }

        self.assertEqual(ref["background"], _extract_set("Background"))
        self.assertEqual(ref["candidate_positional"], _extract_set("Candidate: Positional"))
        self.assertEqual(ref["candidate_gene"], _extract_set("Candidate: Gene"))


if __name__ == "__main__":
    unittest.main()
