"""Regression tests for GVI-301 through GVI-307 algorithmic correctness fixes."""

from __future__ import annotations

import math
import os
import tempfile
import unittest

import openpyxl
import pandas as pd

from gvi import analysis
from gvi import columns as c
from gvi.exporters import VcfExporter, XlsxExporter
from gvi.filters import BooleanFilterTree
from gvi.importers import SnpEffImporter, VcfImporter


class TestAuditBugfixes(unittest.TestCase):
    def test_gvi_301_allele_specific_background_and_positional_keys(self):
        """Distinct alleles stay separate while IUPAC Het codes match their implied Hom alt allele."""
        df = pd.DataFrame(
            {
                c.pool: ["pool_1", "pool_2", "pool_1", "pool_1", "pool_2"],
                c.sample: ["s1", "s2", "s1", "s3", "s4"],
                c.chromo: ["chr1", "chr1", "chr2", "chr2", "chr3"],
                c.pos: [100, 100, 200, 200, 300],
                c.ref: ["C", "C", "G", "G", "A"],
                c.change: ["T", "A", "A", "T", "G"],
                c.gene_id: ["AT1G00001", "AT1G00001", "AT2G00002", "AT2G00002", "AT3G00003"],
                c.hh: ["Hom", "Hom", "Hom", "Hom", "Hom"],
            }
        )
        out = analysis.add_background_mutations(df)
        out = analysis.add_candidate_pos_mutations(out)

        # chr1:100 C>T (pool_1) vs C>A (pool_2) are distinct alleles -> background = 0
        self.assertEqual(list(out[c.background]), [0, 0, 0, 0, 0])
        # chr2:200 G>A (s1) vs G>T (s3) in pool_1 are distinct alleles -> cand_pos = 0
        self.assertEqual(list(out[c.cand_pos]), [0, 0, 0, 0, 0])

        # IUPAC Het codes (G>R == G/A, C>Y == C/T) MUST match their Hom alt alleles;
        # C>M (Het C/A) must NOT match C>T.
        iupac = pd.DataFrame(
            {
                c.pool: ["pool_1", "pool_2", "pool_3", "pool_3", "pool_4", "pool_5"],
                c.sample: ["s1", "s2", "s3", "s4", "s5", "s6"],
                c.chromo: ["chr1", "chr1", "chr2", "chr2", "chr4", "chr4"],
                c.pos: [100, 100, 200, 200, 400, 400],
                c.ref: ["G", "G", "C", "C", "C", "C"],
                c.change: ["A", "R", "T", "Y", "T", "M"],
                c.gene_id: [
                    "AT1G00001",
                    "AT1G00001",
                    "AT2G00002",
                    "AT2G00002",
                    "AT4G00004",
                    "AT4G00004",
                ],
                c.hh: ["Hom", "Het", "Hom", "Het", "Hom", "Het"],
            }
        )
        iupac_out = analysis.add_background_mutations(iupac)
        iupac_out = analysis.add_candidate_pos_mutations(iupac_out)
        self.assertEqual(list(iupac_out[c.background]), [1, 1, 0, 0, 0, 0])
        self.assertEqual(list(iupac_out[c.cand_pos]), [0, 0, 1, 1, 0, 0])
        # Original `ref`/`change` display values are preserved untouched
        self.assertEqual(list(iupac_out[c.change]), ["A", "R", "T", "Y", "T", "M"])
        self.assertNotIn("_gvi_canon_ref", iupac_out.columns)
        self.assertNotIn("_gvi_canon_alt", iupac_out.columns)

    def test_gvi_302_background_excluded_from_cand_gene_and_hh_ratio(self):
        """Background rows do not inflate cand_gene counts or shift cand_gene_hom_ratio."""
        df = pd.DataFrame(
            {
                c.pool: ["pool_1", "pool_2", "pool_3", "pool_3", "pool_1", "pool_2"],
                c.sample: ["s1", "s2", "s3", "s4", "s1", "s2"],
                c.chromo: ["chr1", "chr1", "chr1", "chr1", "chr2", "chr2"],
                c.pos: [100, 100, 500, 600, 900, 900],
                c.ref: ["C", "C", "G", "A", "A", "A"],
                c.change: ["T", "T", "A", "G", "G", "G"],
                # AT1G00001: 2 background (Hom) + 2 novel (1 Het, 1 Hom) -> cand_gene=1, hom_ratio=0.5
                # AT2G00002: background-only -> cand_gene=0, hom_ratio=NaN
                c.gene_id: [
                    "AT1G00001",
                    "AT1G00001",
                    "AT1G00001",
                    "AT1G00001",
                    "AT2G00002",
                    "AT2G00002",
                ],
                c.hh: ["Hom", "Hom", "Het", "Hom", "Hom", "Hom"],
            }
        )
        out = analysis.add_background_mutations(df)
        out = analysis.add_candidate_gene_mutations(out)
        out = analysis.add_candidate_gene_hh_ratios(out)

        at1_bg = out[(out[c.gene_id] == "AT1G00001") & (out[c.background] > 0)]
        at1_novel = out[(out[c.gene_id] == "AT1G00001") & (out[c.background] == 0)]
        self.assertEqual(list(at1_bg[c.cand_gene]), [0, 0])
        self.assertEqual(list(at1_novel[c.cand_gene]), [1, 1])
        self.assertTrue(all(abs(v - 0.5) < 1e-9 for v in out[out[c.gene_id] == "AT1G00001"][c.cand_gene_hom_ratio]))

        at2_rows = out[out[c.gene_id] == "AT2G00002"]
        self.assertEqual(list(at2_rows[c.cand_gene]), [0, 0])
        self.assertTrue(all(math.isnan(v) for v in at2_rows[c.cand_gene_hom_ratio]))

        # Background-only gene rows with NaN hom_ratio must still survive pool pivoting (GVI-307)
        pivots = analysis.analyse_variants(df)
        self.assertEqual(len(pivots["pool_1"]), 2)
        self.assertEqual(len(pivots["Candidate Enriched Allele"]), 2)

    def test_gvi_303_per_sample_format_gt_zygosity_and_no_info_hom(self):
        """VcfImporter reads per-sample FORMAT/GT, skips non-carriers, and works without INFO/HOM."""
        vcf_text = (
            "##fileformat=VCFv4.2\n"
            "##contig=<ID=chr1,length=10000>\n"
            '##INFO=<ID=TYPE,Number=A,Type=String,Description="Type">\n'
            "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Annotations: 'Allele | Effect | Effect_Impact | Gene_ID'\">\n"
            '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">\n'
            "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts_hom\ts_het\ts_ref\ts_miss\n"
            "chr1\t100\t.\tA\tG\t90\tPASS\tTYPE=snp;ANN=G|STOP_GAINED|HIGH|AT1G00001\tGT\t1/1\t0/1\t0/0\t./.\n"
            "chr1\t200\t.\tA\tG,T\t90\tPASS\tTYPE=snp,snp;ANN=G|MISSENSE|MODERATE|AT1G00002,T|STOP_GAINED|HIGH|AT1G00002\tGT\t1/2\t1/1\t0/2\t./.\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "joint_gt.vcf")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(vcf_text)
            df = VcfImporter(data_filter=BooleanFilterTree([])).import_as_dataframe("pool_1", path)

        p100 = df[df[c.pos] == 100]
        self.assertEqual(
            dict(zip(p100[c.sample], p100[c.hh], strict=True)),
            {"s_hom": "Hom", "s_het": "Het"},
        )
        p200_g = df[(df[c.pos] == 200) & (df[c.change] == "G")]
        self.assertEqual(
            dict(zip(p200_g[c.sample], p200_g[c.hh], strict=True)),
            {"s_hom": "Het", "s_het": "Hom"},
        )
        p200_t = df[(df[c.pos] == 200) & (df[c.change] == "T")]
        self.assertEqual(
            dict(zip(p200_t[c.sample], p200_t[c.hh], strict=True)),
            {"s_hom": "Het", "s_ref": "Het"},
        )

    def test_gvi_304_highest_impact_eff_and_ann_selection(self):
        """split_effects selects highest severity (HIGH > MODERATE > LOW > MODIFIER) per ALT allele."""
        ann_vcf = (
            "##fileformat=VCFv4.2\n"
            "##contig=<ID=chr1,length=10000>\n"
            '##INFO=<ID=TYPE,Number=A,Type=String,Description="Type">\n'
            '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Hom">\n'
            "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Functional annotations: 'Allele | Effect | Effect_Impact | Gene_ID'\">\n"
            '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">\n'
            "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts1\n"
            "chr1\t100\t.\tA\tG,T\t90\tPASS\tTYPE=snp,snp;HOM;"
            "ANN=G|UPSTREAM|MODIFIER|AT1G00001,G|STOP_GAINED|HIGH|AT1G00001,T|SYNONYMOUS_CODING|LOW|AT1G00002,T|MISSENSE|MODERATE|AT1G00002"
            "\tGT\t1/2\n"
        )
        eff_vcf = (
            "##fileformat=VCFv4.2\n"
            "##contig=<ID=chr1,length=10000>\n"
            '##INFO=<ID=VARTYPE,Number=A,Type=String,Description="Type">\n'
            '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Hom">\n'
            "##INFO=<ID=EFF,Number=.,Type=String,Description=\"Format: 'Effect ( Effect_Impact | Gene_ID )'\">\n"
            '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">\n'
            "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts1\n"
            "chr1\t200\t.\tC\tT\t90\tPASS\tVARTYPE=SNP;HOM;"
            "EFF=DOWNSTREAM(MODIFIER|AT1G00003),SPLICE_SITE_ACCEPTOR(HIGH|AT1G00003),NON_SYNONYMOUS_CODING(MODERATE|AT1G00003)"
            "\tGT\t1/1\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            p_ann = os.path.join(tmp, "ann.vcf")
            p_eff = os.path.join(tmp, "eff.vcf")
            with open(p_ann, "w", encoding="utf-8") as fh:
                fh.write(ann_vcf)
            with open(p_eff, "w", encoding="utf-8") as fh:
                fh.write(eff_vcf)
            imp = VcfImporter(data_filter=BooleanFilterTree([]))
            df_ann = imp.import_as_dataframe("pool_1", p_ann)
            df_eff = imp.import_as_dataframe("pool_1", p_eff)

        by_alt = dict(zip(df_ann[c.change], zip(df_ann[c.effect], df_ann[c.effect_impact], strict=True), strict=True))
        self.assertEqual(by_alt["G"], ("STOP_GAINED", "HIGH"))
        self.assertEqual(by_alt["T"], ("MISSENSE", "MODERATE"))
        self.assertEqual(list(df_eff[c.effect]), ["SPLICE_SITE_ACCEPTOR"])
        self.assertEqual(list(df_eff[c.effect_impact]), ["HIGH"])

    def test_gvi_305_xlsx_conditional_formatting_stop_if_true(self):
        """Conditional formatting rules carry stopIfTrue=True in Gray > Yellow > Green order."""
        df = pd.DataFrame(
            {
                c.chromo: ["chr1", "chr2"],
                c.pos: [100, 200],
                c.background: [1, 0],
                c.cand_pos: [1, 1],
                c.cand_gene: [1, 1],
            }
        )
        with tempfile.TemporaryDirectory() as tmp:
            out = XlsxExporter(os.path.join(tmp, "precedence")).export({"pool_1": df})
            wb = openpyxl.load_workbook(out)
            ws = wb["pool_1"]
            rules = [r for cf in ws.conditional_formatting for r in cf.rules]
            self.assertEqual(len(rules), 3)
            self.assertTrue(all(r.stopIfTrue is True for r in rules))
            self.assertEqual(
                [r.formula[0] for r in rules],
                ["$C2>0", "$D2>0", "$E2>0"],
            )

    def test_gvi_306_ne_operator_three_valued_na_semantics(self):
        """`ne` excludes NA/NaN rows across numeric, string, boolean, and categorical columns."""
        df = pd.DataFrame(
            {
                "f": [1.0, float("nan"), 2.0],
                "s": ["SYN", None, "STOP"],
                "cat": pd.Categorical(["A", None, "B"]),
            }
        )
        out_f = BooleanFilterTree([{"name": "f_ne", "include": {"column": "f", "ne": 1.0}}]).apply(df)
        self.assertEqual(list(out_f["s"]), ["STOP"])

        out_s = BooleanFilterTree([{"name": "s_ne", "include": {"column": "s", "ne": "SYN"}}]).apply(df)
        self.assertEqual(list(out_s["s"]), ["STOP"])

        out_cat = BooleanFilterTree([{"name": "c_ne", "include": {"column": "cat", "ne": "A"}}]).apply(df)
        self.assertEqual(list(out_cat["s"]), ["STOP"])

        # exclude: eq still retains NA rows (negation of eq)
        out_exc = BooleanFilterTree([{"name": "s_exc", "exclude": {"column": "s", "eq": "SYN"}}]).apply(df)
        self.assertEqual(len(out_exc), 2)

    def test_gvi_307_pivot_pool_preserves_missing_category_and_nan_rows(self):
        """pivot_pool retains rows with NaN/None in CATEGORY and float index columns."""
        df = pd.DataFrame(
            {
                c.chromo: pd.Categorical(["chr1", "chr1", "chr2"]),
                c.pos: [100, 100, 200],
                c.hh: pd.Categorical(["Hom", None, "Het"]),
                c.cand_gene_hom_ratio: [1.0, float("nan"), 0.0],
                c.sample: pd.Categorical(["s1", "s2", "s1"], categories=["s1", "s2", "unused"]),
            }
        )
        pivoted = analysis.pivot_pool([c.chromo, c.pos, c.hh, c.cand_gene_hom_ratio], "pool_1", df)
        self.assertEqual(len(pivoted), 3)
        self.assertNotIn("unused", pivoted.columns)
        self.assertEqual(set(pivoted.columns), {c.chromo, c.pos, c.hh, c.cand_gene_hom_ratio, "s1", "s2"})

    def test_gvi_402_multiple_isoform_impacts_vcf_snpeff_and_export(self):
        """GVI-402 surfaces Y/N Multiple Isoform Impacts across VCF, SnpEff TXT, and VCF export."""
        ann_vcf = (
            "##fileformat=VCFv4.2\n"
            "##contig=<ID=chr1,length=10000>\n"
            '##INFO=<ID=TYPE,Number=A,Type=String,Description="Type">\n'
            '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Hom">\n'
            "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Functional annotations: 'Allele | Effect | Effect_Impact | Gene_ID'\">\n"
            '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">\n'
            "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts1\n"
            # Multi-isoform differing impacts -> Y
            "chr1\t100\t.\tA\tG\t90\tPASS\tTYPE=snp;HOM;"
            "ANN=G|UPSTREAM|MODIFIER|AT1G00001,G|STOP_GAINED|HIGH|AT1G00001\tGT\t1/1\n"
            # Multi-isoform identical (impact, effect) -> N
            "chr1\t200\t.\tC\tT\t90\tPASS\tTYPE=snp;HOM;"
            "ANN=T|MISSENSE|MODERATE|AT1G00002,T|MISSENSE|MODERATE|AT1G00002\tGT\t1/1\n"
            # Single isoform -> N
            "chr1\t300\t.\tG\tA\t90\tPASS\tTYPE=snp;HOM;"
            "ANN=A|MISSENSE|MODERATE|AT1G00003\tGT\t1/1\n"
        )
        snpeff_txt = (
            "# Chromo\tPosition\tReference\tChange\tHomozygous\tGene_ID\tEffect\tEffect_Impact\n"
            "chr1\t100\tA\tG\tHom\tAT1G00001\tSTOP_GAINED\tHIGH\n"
            "chr1\t100\tA\tG\tHom\tAT1G00001\tINTRON\tMODIFIER\n"
            "chr1\t200\tC\tT\tHom\tAT1G00002\tNON_SYNONYMOUS_CODING\tMODERATE\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            vcf_path = os.path.join(tmp, "iso.vcf")
            txt_path = os.path.join(tmp, "iso.snpeff")
            with open(vcf_path, "w", encoding="utf-8") as fh:
                fh.write(ann_vcf)
            with open(txt_path, "w", encoding="utf-8") as fh:
                fh.write(snpeff_txt)

            # Even with Select Columns omitting multi_isoform_impacts, it is retained
            vcf_imp = VcfImporter(
                data_filter=BooleanFilterTree([]),
                select=[c.chromo, c.pos, c.ref, c.change, c.hh, c.gene_id, c.effect],
            )
            vcf_df = vcf_imp.import_as_dataframe("pool_1", vcf_path)
            assert vcf_df is not None
            self.assertIn(c.multi_isoform_impacts, vcf_df.columns)
            self.assertEqual(
                dict(zip(vcf_df[c.pos], vcf_df[c.multi_isoform_impacts], strict=True)),
                {100: "Y", 200: "N", 300: "N"},
            )

            # Export to VCF and verify GVI_MULTI_ISOFORM_IMPACT INFO tag
            tables = analysis.analyse_variants(vcf_df)
            out_vcf = VcfExporter(
                os.path.join(tmp, "out.vcf"),
                provenance=vcf_imp.provenance,
            ).export(tables)
            with open(out_vcf, encoding="utf-8") as fh:
                text = fh.read()
            self.assertIn("##INFO=<ID=GVI_MULTI_ISOFORM_IMPACT,", text)
            self.assertIn("GVI_MULTI_ISOFORM_IMPACT=Y", text)
            self.assertIn("GVI_MULTI_ISOFORM_IMPACT=N", text)

            # SnpEff TXT retains Y/N across multiple isoform lines for the same allele
            txt_imp = SnpEffImporter(
                data_filter=BooleanFilterTree([]),
                select=[c.chromo, c.pos, c.ref, c.change, c.hh, c.gene_id, c.effect],
            )
            txt_df = txt_imp.import_as_dataframe("pool_1", txt_path)
            assert txt_df is not None
            self.assertIn(c.multi_isoform_impacts, txt_df.columns)
            by_pos = txt_df.groupby(c.pos)[c.multi_isoform_impacts].apply(set).to_dict()
            self.assertEqual(by_pos, {100: {"Y"}, 200: {"N"}})


if __name__ == "__main__":
    unittest.main()
