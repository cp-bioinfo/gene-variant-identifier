"""Tests for GVI-013 protocols, plugin discovery, pure analysis, configurable defaults, and VCF provenance."""

from __future__ import annotations

import os
import tempfile
import unittest
from collections.abc import Mapping
from importlib import metadata
from unittest.mock import patch

import pandas as pd
import xlsxwriter

from gvi import GeneVariantIdentifier, analysis, registry
from gvi import columns as c
from gvi.exporters import XlsxExporter
from gvi.importers import FlaggedGenesImporter, SnpEffImporter, VcfImporter
from gvi.protocols import ResultExporter, VariantImporter
from tests.oracle_capture import FIXTURES_DIR


class _StubCsvImporter:
    def can_load(self, filename: str) -> bool:
        return filename.endswith(".stub")

    def import_as_dataframe(self, pool_dir: str, filename: str) -> pd.DataFrame:
        df = pd.DataFrame(
            {
                c.chromo: ["chr1"],
                c.pos: [123],
                c.ref: ["A"],
                c.change: ["G"],
                c.change_type: ["SNP"],
                c.hh: ["HOMOZYGOUS"],
                c.gene_id: ["BRCA1"],
                c.pool: [pool_dir],
                c.sample: [os.path.splitext(os.path.basename(filename))[0]],
            }
        )
        for col in (c.chromo, c.ref, c.change, c.change_type, c.hh, c.pool, c.sample):
            df[col] = df[col].astype("category")
        return df


class _StubExporter:
    def __init__(self, basename: str) -> None:
        self.basename = basename
        self.exported_keys: list[str] = []

    def export(self, dataframes: Mapping[str, pd.DataFrame]) -> str:
        self.exported_keys = list(dataframes.keys())
        return f"{self.basename}.stub_out"


class TestProtocolsRegistryAndHardening(unittest.TestCase):
    def test_builtin_classes_satisfy_protocols(self):
        self.assertIsInstance(VcfImporter(), VariantImporter)
        self.assertIsInstance(SnpEffImporter(), VariantImporter)
        self.assertIsInstance(XlsxExporter("out"), ResultExporter)
        self.assertIsInstance(_StubCsvImporter(), VariantImporter)
        self.assertIsInstance(_StubExporter("out"), ResultExporter)

    def test_custom_loader_exporter_and_non_arabidopsis_defaults(self):
        with tempfile.TemporaryDirectory() as tmp:
            pool_1 = os.path.join(tmp, "pool_1")
            pool_2 = os.path.join(tmp, "pool_2")
            os.mkdir(pool_1)
            os.mkdir(pool_2)
            for path in (
                os.path.join(pool_1, "s1.stub"),
                os.path.join(pool_1, "s2.stub"),
                os.path.join(pool_2, "s3.stub"),
            ):
                with open(path, "w", encoding="utf-8") as fh:
                    fh.write("stub\n")

            flagged_path = os.path.join(tmp, "human_genes.xlsx")
            wb = xlsxwriter.Workbook(flagged_path)
            ws = wb.add_worksheet("Cancer")
            ws.write(0, 0, "Gene")
            ws.write(1, 0, "BRCA1")
            ws.write(2, 0, "TP53")
            wb.close()

            exporter = _StubExporter(os.path.join(tmp, "report"))
            gvi = GeneVariantIdentifier(
                tmp,
                filters=[],
                select=[c.chromo, c.pos, c.ref, c.change, c.change_type, c.hh, c.gene_id],
                flagged_genes_path=flagged_path,
                flagged_genes_details=True,
                exporter=exporter,
                loaders=[_StubCsvImporter()],
                gene_id_pattern=r"^[A-Z0-9]+$",
                hom_value="HOMOZYGOUS",
            )
            out = gvi.apply()
            self.assertTrue(out.endswith(".stub_out"))
            self.assertIn("Flagged Gene", exporter.exported_keys)

            loaded = gvi.load_dataframes()
            pivots = gvi.analyse(loaded)
            bg_df = pivots["Background"]
            self.assertEqual(len(bg_df), 3)
            self.assertTrue(bool(bg_df.loc[0, c.flagged_gene]))
            # GVI-302: all rows in this fixture are background (chr1:123 A>G across pool_1 & pool_2),
            # so cand_gene is 0 and cand_gene_hom_ratio is omitted when no non-background rows exist.
            self.assertEqual(int(bg_df.loc[0, c.cand_gene]), 0)
            self.assertNotIn(c.cand_gene_hom_ratio, bg_df.columns)

    def test_pure_in_memory_analysis_without_disk_io(self):
        df = pd.DataFrame(
            {
                c.pool: pd.Categorical(["p1", "p1", "p2"]),
                c.sample: pd.Categorical(["s1", "s2", "s3"]),
                c.chromo: pd.Categorical(["chr1", "chr1", "chr2"]),
                c.pos: [100, 100, 500],
                c.gene_id: ["GENE_A", "GENE_A", "GENE_A"],
                c.hh: pd.Categorical(["Hom", "Het", "Hom"]),
            }
        )
        results = analysis.analyse_variants(df)
        self.assertEqual(
            list(results.keys()),
            [
                "p1",
                "p2",
                "Background",
                "Candidate Functional Sibling/Clone",
                "Candidate Enriched Allele",
            ],
        )
        self.assertTrue(results["Background"].empty)
        self.assertEqual(len(results["Candidate Functional Sibling/Clone"]), 2)
        self.assertEqual(len(results["Candidate Enriched Allele"]), 3)

    def test_vcf_importer_captures_source_header_provenance(self):
        gvi = GeneVariantIdentifier(os.path.join(FIXTURES_DIR, "vcf_pools"))
        gvi.load_dataframes()
        prov = gvi.vcf_provenance
        self.assertEqual(len(prov), 2)
        by_pool = {item.pool: item for item in prov}
        self.assertIn("EFF", by_pool["pool_1"].info_ids)
        self.assertIn("TYPE", by_pool["pool_1"].info_ids)
        self.assertEqual(by_pool["pool_1"].samples, ("vcf_s1", "vcf_s2"))
        self.assertIn("##source=synthetic_snpeff_eff_fixture", by_pool["pool_1"].header_text)
        self.assertIn("ANN", by_pool["pool_2"].info_ids)
        self.assertIn("VARTYPE", by_pool["pool_2"].info_ids)
        self.assertEqual(by_pool["pool_2"].samples, ("vcf_s3",))

    def test_entry_point_discovery_and_unknown_exporter_error(self):
        class _FakeEntryPoint:
            def __init__(self, name, obj):
                self.name = name
                self._obj = obj

            def load(self):
                return self._obj

        def _fake_eps(*, group: str):
            if group == registry.EXPORTER_ENTRY_POINT_GROUP:
                return [_FakeEntryPoint("stub", _StubExporter)]
            if group == registry.IMPORTER_ENTRY_POINT_GROUP:
                return [_FakeEntryPoint("stub", _StubCsvImporter)]
            return []

        with patch.object(metadata, "entry_points", side_effect=_fake_eps):
            self.assertIn("stub", registry.discover_importers())
            self.assertIn("stub", registry.discover_exporters())
            exp = registry.create_exporter("stub", basename="demo")
            self.assertIsInstance(exp, _StubExporter)

        with self.assertRaisesRegex(ValueError, "Unknown exporter format"):
            registry.create_exporter("not_a_format", basename="demo")

    def test_flagged_genes_importer_allows_disabled_regex_for_arbitrary_ids(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "custom.xlsx")
            wb = xlsxwriter.Workbook(path)
            ws = wb.add_worksheet("Custom")
            ws.write(0, 0, "Header")
            ws.write(1, 0, "ENSG00000139618")
            wb.close()
            df = FlaggedGenesImporter(path=tmp, filename="custom.xlsx", gene_id_pattern=None).load()
            self.assertIn("ENSG00000139618", df.index)

    def test_top_level_python_library_api_with_pathlib_and_run(self):
        from pathlib import Path

        from gvi import BooleanFilterTree, GeneVariantIdentifier, analyse_variants

        pool_dir = Path(FIXTURES_DIR) / "snpeff_pools"
        tree = BooleanFilterTree.from_yaml(pool_dir / "gene_variant_identifier.yaml")
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "should_not_be_created.xlsx"
            gvi = GeneVariantIdentifier(
                pool_dir,
                filters=tree,
                flagged_genes_path=pool_dir / "flagged_genes.xlsx",
                flagged_genes_details=True,
                output_basename=out_path,
            )
            tables = gvi.run()
            self.assertIn("Candidate Enriched Allele", tables)
            self.assertFalse(out_path.exists())
            self.assertIs(gvi.last_results, tables)
            self.assertIs(analyse_variants, analysis.analyse_variants)


if __name__ == "__main__":
    unittest.main()
