"""Tests for GVI-021 provenance-preserving VCF / VCF.GZ / BCF exporter."""

from __future__ import annotations

import os
import shutil
import tempfile
import unittest

import pysam
from pysam import VariantFile
from typer.testing import CliRunner

from gvi import GeneVariantIdentifier, __version__
from gvi.cli import app
from tests.oracle_capture import FIXTURES_DIR


class TestVcfExporter(unittest.TestCase):
    def test_vcf_export_preserves_headers_genotypes_and_adds_gvi_provenance(self):
        with tempfile.TemporaryDirectory() as tmp:
            pool_root = os.path.join(tmp, "vcf_pools")
            shutil.copytree(os.path.join(FIXTURES_DIR, "vcf_pools"), pool_root)
            out_vcf = os.path.join(tmp, "candidates.vcf")

            gvi = GeneVariantIdentifier(
                pool_root,
                output_basename=out_vcf,
                exporter_format="vcf",
            )
            result_path = gvi.apply()
            self.assertEqual(result_path, out_vcf)
            self.assertTrue(os.path.isfile(out_vcf))

            with VariantFile(out_vcf) as vcf_in:
                header_text = str(vcf_in.header)
                # Upstream provenance headers carried forward from both source VCFs
                self.assertIn("##source=synthetic_snpeff_eff_fixture", header_text)
                self.assertIn("##source=synthetic_snpeff_ann_fixture", header_text)
                self.assertIn("##gene_variant_identifier=<", header_text)
                self.assertIn(f'Version="{__version__}"', header_text)
                self.assertIn("EFF", vcf_in.header.info)
                self.assertIn("ANN", vcf_in.header.info)
                self.assertIn("GVI_BACKGROUND", vcf_in.header.info)
                self.assertIn("GVI_CAND_POS", vcf_in.header.info)
                self.assertIn("GVI_CAND_GENE", vcf_in.header.info)
                self.assertIn("GVI_GENE_HOM_RATIO", vcf_in.header.info)
                self.assertIn("GVI_CATEGORY", vcf_in.header.info)
                self.assertEqual(list(vcf_in.header.samples), ["vcf_s1", "vcf_s2", "vcf_s3"])

                records = list(vcf_in)
                # 5 unique variant loci survive filtering (chr2:9900 SYNONYMOUS_CODING was filtered out)
                coords = [(rec.chrom, rec.pos, rec.ref, rec.alts) for rec in records]
                self.assertEqual(
                    coords,
                    [
                        ("chr1", 1000, "A", ("G",)),
                        ("chr1", 2500, "C", ("T",)),
                        ("chr2", 3100, "G", ("A",)),
                        ("chr2", 3600, "C", ("A",)),
                        ("chr3", 5000, "A", ("G", "T")),
                    ],
                )

                # chr1:1000 shared across pool_1 and pool_2 -> merged genotypes & Background classification
                rec_bg = records[0]
                self.assertEqual(rec_bg.info["GVI_BACKGROUND"], 1)
                self.assertEqual(set(rec_bg.info["GVI_POOL"]), {"pool_1", "pool_2"})
                self.assertIn("Background", rec_bg.info["GVI_CATEGORY"])
                self.assertEqual(rec_bg.samples["vcf_s1"]["GT"], (1, 1))
                self.assertEqual(rec_bg.samples["vcf_s2"]["GT"], (1, 1))
                self.assertEqual(rec_bg.samples["vcf_s3"]["GT"], (1, 1))

                # chr1:2500 only in pool_1 -> Candidate_Functional_Sibling_Clone & Candidate_Enriched_Allele, vcf_s3 has missing GT
                rec_cp = records[1]
                self.assertEqual(rec_cp.info["GVI_BACKGROUND"], 0)
                self.assertEqual(rec_cp.info["GVI_CAND_POS"], 1)
                self.assertIn("Candidate_Functional_Sibling_Clone", rec_cp.info["GVI_CATEGORY"])
                self.assertEqual(rec_cp.samples["vcf_s1"]["GT"], (1, 1))
                self.assertEqual(rec_cp.samples["vcf_s3"]["GT"], (None, None))

                # chr3:5000 multi-allelic record preserved intact
                rec_multi = records[4]
                self.assertEqual(rec_multi.alts, ("G", "T"))
                self.assertEqual(rec_multi.samples["vcf_s3"]["GT"], (1, 2))

    def test_vcf_gz_and_bcf_formats_and_cli_integration(self):
        runner = CliRunner()
        with tempfile.TemporaryDirectory() as tmp:
            pool_root = os.path.join(tmp, "vcf_pools")
            shutil.copytree(os.path.join(FIXTURES_DIR, "vcf_pools"), pool_root)

            for fmt, filename in (("vcf.gz", "out.vcf.gz"), ("bcf", "out.bcf")):
                with self.subTest(fmt=fmt):
                    out_path = os.path.join(tmp, filename)
                    res = runner.invoke(
                        app,
                        [pool_root, "--format", fmt, "--output", out_path, "--quiet"],
                    )
                    self.assertEqual(res.exit_code, 0, msg=res.output)
                    self.assertEqual(res.stdout.strip(), out_path)
                    with VariantFile(out_path) as vf:
                        self.assertEqual(len(list(vf)), 5)
                        self.assertIn("##gene_variant_identifier=<", str(vf.header))

    def test_vcf_export_rejects_snpeff_txt_only_inputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            pool_root = os.path.join(tmp, "snpeff_pools")
            shutil.copytree(os.path.join(FIXTURES_DIR, "snpeff_pools"), pool_root)
            gvi = GeneVariantIdentifier(
                pool_root,
                output_basename=os.path.join(tmp, "bad.vcf"),
                exporter_format="vcf",
            )
            with self.assertRaisesRegex(ValueError, "VCF export requires VCF inputs"):
                gvi.apply()

    def test_vcf_exporter_synthesizes_missing_contigs_for_tabix_indexing(self):
        """Core-facility VCFs often omit ##contig headers; exporter synthesizes them cleanly."""
        vcf_no_contigs = (
            "##fileformat=VCFv4.2\n"
            '##INFO=<ID=VARTYPE,Number=A,Type=String,Description="Variant type">\n'
            '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Hom">\n'
            "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Functional annotations: 'Effect | Effect_Impact | Gene_Name | Gene_ID'\">\n"
            '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">\n'
            "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts1\n"
            "2\t500\t.\tC\tT\t90\tPASS\tVARTYPE=SNP;HOM;ANN=STOP_GAINED|HIGH|G2|AT2G00002\tGT\t1/1\n"
            "1\t100\t.\tG\tA\t95\tPASS\tVARTYPE=SNP;HOM;ANN=STOP_GAINED|HIGH|G1|AT1G00001\tGT\t1/1\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            p1 = os.path.join(tmp, "pool_a")
            os.makedirs(p1)
            with open(os.path.join(p1, "s1.vcf"), "w", encoding="utf-8") as fh:
                fh.write(vcf_no_contigs)
            out_gz = os.path.join(tmp, "out.vcf.gz")
            gvi = GeneVariantIdentifier(tmp, output_basename=out_gz, exporter_format="vcf.gz")
            written = gvi.apply()
            pysam.tabix_index(written, preset="vcf", force=True)
            with pysam.VariantFile(written) as vf:
                self.assertEqual(list(vf.header.contigs), ["chr1", "chr2"])
                self.assertEqual(
                    [(r.chrom, r.pos) for r in vf.fetch()], [("chr1", 100), ("chr2", 500)]
                )


if __name__ == "__main__":
    unittest.main()
