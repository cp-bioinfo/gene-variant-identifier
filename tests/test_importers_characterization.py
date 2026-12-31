"""Characterization tests for Config, SnpEff, VCF, and FlaggedGenes importers."""

import os
import tempfile
import unittest

from gvi import columns as c
from gvi.filters import BooleanFilterTree
from gvi.importers import (
    ConfigImporter,
    FlaggedGenesImporter,
    SnpEffImporter,
    VcfImporter,
)
from tests.oracle_capture import FIXTURES_DIR


class TestImportersCharacterization(unittest.TestCase):
    def test_config_importer_valid_and_missing(self):
        cfg = ConfigImporter(os.path.join(FIXTURES_DIR, "snpeff_pools")).load()
        self.assertIn("Filters", cfg)
        self.assertIn("Select Columns", cfg)

        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(ConfigImporter(tmp).load(), {})

    def test_snpeff_importer_can_load_and_corrupt_inputs(self):
        valid_txt = os.path.join(FIXTURES_DIR, "snpeff_pools", "pool_1", "sample_a.txt")
        self.assertTrue(SnpEffImporter.can_load(valid_txt))

        with tempfile.TemporaryDirectory() as tmp:
            # Missing '# Chromo' header
            no_hdr = os.path.join(tmp, "no_header.txt")
            with open(no_hdr, "w", encoding="utf-8") as fh:
                fh.write("# just a comment\nfoo\tbar\n")
            self.assertFalse(SnpEffImporter.can_load(no_hdr))

            # Non-UTF8 binary file
            binary = os.path.join(tmp, "binary.bin")
            with open(binary, "wb") as fh:
                fh.write(b"\x80\x81\xfe\xff")
            self.assertFalse(SnpEffImporter.can_load(binary))

            importer = SnpEffImporter(data_filter=BooleanFilterTree([]))
            self.assertIsNone(importer.import_as_dataframe("pool_1", no_hdr))

    def test_snpeff_importer_normalizes_alias_and_drops_unmapped_column(self):
        valid_txt = os.path.join(FIXTURES_DIR, "snpeff_pools", "pool_1", "sample_a.txt")
        importer = SnpEffImporter(data_filter=BooleanFilterTree([]))
        df = importer.import_as_dataframe("pool_1", valid_txt)
        # 'Trancript_ID' (SnpEff 3.3c typo) normalizes to c.transcript_id
        self.assertIn(c.transcript_id, df.columns)
        self.assertNotIn("Extra_Unmapped", df.columns)
        self.assertEqual(list(df[c.sample].unique()), ["sample_a"])
        self.assertEqual(list(df[c.pool].unique()), ["pool_1"])

    def test_vcf_importer_can_load_and_missing_required_headers(self):
        eff_vcf = os.path.join(FIXTURES_DIR, "vcf_pools", "pool_1", "eff_sample.vcf")
        snpeff_txt = os.path.join(FIXTURES_DIR, "snpeff_pools", "pool_1", "sample_a.txt")
        self.assertTrue(VcfImporter.can_load(eff_vcf))
        self.assertFalse(VcfImporter.can_load(snpeff_txt))

        importer = VcfImporter(data_filter=BooleanFilterTree([]))

        # Surgical corruption: omit TYPE/VARTYPE, HOM, or EFF/ANN one at a time
        header_variants = [
            (
                "missing_type",
                "##fileformat=VCFv4.2\n"
                "##contig=<ID=chr1,length=10000>\n"
                '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Hom">\n'
                "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Annotations: 'Effect | Gene_ID'\">\n"
                "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts1\n",
            ),
            (
                "missing_hom",
                "##fileformat=VCFv4.2\n"
                "##contig=<ID=chr1,length=10000>\n"
                '##INFO=<ID=TYPE,Number=A,Type=String,Description="Type">\n'
                "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Annotations: 'Effect | Gene_ID'\">\n"
                "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts1\n",
            ),
            (
                "missing_eff_ann",
                "##fileformat=VCFv4.2\n"
                "##contig=<ID=chr1,length=10000>\n"
                '##INFO=<ID=TYPE,Number=A,Type=String,Description="Type">\n'
                '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Hom">\n'
                "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts1\n",
            ),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            for name, content in header_variants:
                with self.subTest(case=name):
                    path = os.path.join(tmp, name + ".vcf")
                    with open(path, "w", encoding="utf-8") as fh:
                        fh.write(content)
                    self.assertIsNone(importer.import_as_dataframe("pool_1", path))

    def test_vcf_importer_derives_gene_id_from_gene_name_when_best_match(self):
        vcf_text = (
            "##fileformat=VCFv4.2\n"
            "##contig=<ID=chr1,length=10000>\n"
            '##INFO=<ID=TYPE,Number=A,Type=String,Description="Type">\n'
            '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Hom">\n'
            "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Annotations: 'Effect | Gene_Name | Transcript_ID'\">\n"
            '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">\n'
            "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts1\n"
            "chr1\t100\t.\tA\tG\t90\tPASS\tTYPE=snp;HOM;ANN=STOP_GAINED|AT1G12345|not_a_transcript\tGT\t1/1\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "gene_name_source.vcf")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(vcf_text)
            importer = VcfImporter(data_filter=BooleanFilterTree([]))
            df = importer.import_as_dataframe("pool_1", path)
            self.assertEqual(list(df[c.gene_id]), ["AT1G12345"])

    def test_vcf_importer_missing_integer_exon_rank_fills_negative_one_safely(self):
        """GVI-006: Missing integer fields fill with -1 without uint64 OverflowError."""
        vcf_text = (
            "##fileformat=VCFv4.2\n"
            "##contig=<ID=chr1,length=10000>\n"
            '##INFO=<ID=TYPE,Number=A,Type=String,Description="Type">\n'
            '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Hom">\n'
            "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Annotations: 'Effect | Gene_ID | Exon_Rank'\">\n"
            '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">\n'
            "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts1\n"
            "chr1\t100\t.\tA\tG\t90\tPASS\tTYPE=snp;HOM;ANN=INTERGENIC|AT1G12345|\tGT\t1/1\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "missing_exon_rank.vcf")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(vcf_text)
            importer = VcfImporter(data_filter=BooleanFilterTree([]))
            df = importer.import_as_dataframe("pool_1", path)
            self.assertEqual(list(df[c.exon_rank]), [-1])
            self.assertEqual(str(df[c.exon_rank].dtype), "int64")

    def test_vcf_importer_normalizes_and_types_known_fields_despite_unknown_extra_field(self):
        """GVI-005: Unrecognized extra ANN/EFF subfields do not disable typing on recognized columns."""
        vcf_text = (
            "##fileformat=VCFv4.2\n"
            "##contig=<ID=chr1,length=10000>\n"
            '##INFO=<ID=TYPE,Number=A,Type=String,Description="Type">\n'
            '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Hom">\n'
            "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Annotations: 'Effect | Unknown_Extra | Gene_ID | Exon_Rank'\">\n"
            '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">\n'
            "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts1\n"
            "chr1\t100\t.\tA\tG\t90\tPASS\tTYPE=snp;HOM;ANN=STOP_GAINED|foo|AT1G12345|\tGT\t1/1\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "extra_field.vcf")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(vcf_text)
            importer = VcfImporter(data_filter=BooleanFilterTree([]))
            df = importer.import_as_dataframe("pool_1", path)
            self.assertIn(c.gene_id, df.columns)
            self.assertIn("Unknown_Extra", df.columns)
            self.assertEqual(df[c.chromo].dtype.name, "category")
            self.assertEqual(list(df[c.exon_rank]), [-1])
            self.assertEqual(list(df[c.gene_id]), ["AT1G12345"])

    def test_vcf_importer_matches_mitochondrial_genes_and_defensive_multiallelic(self):
        """GVI-005: Shared gene-ID regex matches ATMG/ATCG and defensive handling covers missing ALT / short TYPE / allele-matched ANN."""
        vcf_text = (
            "##fileformat=VCFv4.2\n"
            "##contig=<ID=chrM,length=366924>\n"
            '##INFO=<ID=TYPE,Number=A,Type=String,Description="Type">\n'
            '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Hom">\n'
            "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Annotations: 'Allele | Effect | Gene_Name | Transcript_ID'\">\n"
            '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">\n'
            "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts1\n"
            "chrM\t100\t.\tA\t.\t90\tPASS\tTYPE=snp;HOM;ANN=G|STOP_GAINED|MITO1|ATMG00001.1\tGT\t0/0\n"
            "chrM\t200\t.\tA\tG,T\t90\tPASS\tTYPE=snp;HOM;ANN=G|STOP_GAINED|MITO1|ATMG00001.1,T|MISSENSE|MITO1|ATMG00001.2\tGT\t1/2\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "mito_multi.vcf")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(vcf_text)
            importer = VcfImporter(data_filter=BooleanFilterTree([]))
            df = importer.import_as_dataframe("pool_1", path)
            # First record (ALT='.') skipped safely; second produces 2 allele-specific rows with ATMG00001 derived
            self.assertEqual(len(df), 2)
            self.assertEqual(list(df[c.gene_id]), ["ATMG00001", "ATMG00001"])
            self.assertEqual(list(df[c.effect]), ["STOP_GAINED", "MISSENSE"])
            self.assertEqual(list(df[c.change_type]), ["SNP", "SNP"])

    def test_flagged_genes_importer_modes_and_missing_file(self):
        root = os.path.join(FIXTURES_DIR, "snpeff_pools")
        detailed = FlaggedGenesImporter(
            path=root, filename="flagged_genes.xlsx", details=True
        ).load()
        self.assertEqual(list(detailed.columns), [c.flagged_gene, "Pathway_A", "Pathway_B"])
        self.assertEqual(
            list(detailed.index),
            ["AT1G00002", "AT2G99999.1", "AT3G12345", "ATMG00001"],
        )
        self.assertTrue(bool(detailed.loc["AT3G12345", "Pathway_A"]))
        self.assertTrue(bool(detailed.loc["AT3G12345", "Pathway_B"]))
        self.assertFalse(bool(detailed.loc["ATMG00001", "Pathway_A"]))
        self.assertTrue(bool(detailed.loc["ATMG00001", "Pathway_B"]))

        summary_only = FlaggedGenesImporter(
            path=root, filename="flagged_genes.xlsx", details=False
        ).load()
        self.assertEqual(list(summary_only.columns), [c.flagged_gene])

        missing = FlaggedGenesImporter(path=root, filename="does_not_exist.xlsx").load()
        self.assertIsNone(missing)

    def test_config_importer_falls_back_to_legacy_gene_compare_yaml(self):
        with tempfile.TemporaryDirectory() as tmp:
            legacy_path = os.path.join(tmp, "gene_compare.yaml")
            with open(legacy_path, "w", encoding="utf-8") as fh:
                fh.write("Flagged Genes Details: yes\nSelect Columns: [chromo, pos]\n")
            loaded = ConfigImporter(path=tmp).load()
            self.assertEqual(loaded["Flagged Genes Details"], True)
            self.assertEqual(loaded["Select Columns"], ["chromo", "pos"])

            # Modern filename takes precedence when both exist
            modern_path = os.path.join(tmp, "gene_variant_identifier.yaml")
            with open(modern_path, "w", encoding="utf-8") as fh:
                fh.write("Select Columns: [gene_id]\n")
            loaded_modern = ConfigImporter(path=tmp).load()
            self.assertEqual(loaded_modern["Select Columns"], ["gene_id"])


if __name__ == "__main__":
    unittest.main()
