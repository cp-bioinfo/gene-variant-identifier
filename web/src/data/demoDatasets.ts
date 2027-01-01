/**
 * Bundled synthetic multi-pool SnpEff & VCF demo datasets so visitors can run
 * and explore the complete GUI-first workflow locally in one click.
 */

import { COL } from "../engine/columns.ts";
import type { RuleSpec } from "../engine/filterTree.ts";
import type { FlaggedGeneList } from "../engine/flaggedGenes.ts";
import type { InputPoolFile } from "../engine/pipeline.ts";

const enc = new TextEncoder();

export interface DemoBundle {
  readonly id: "snpeff" | "vcf";
  readonly label: string;
  readonly description: string;
  readonly files: readonly InputPoolFile[];
  readonly filterRules: readonly RuleSpec[];
  readonly selectColumns: readonly string[];
  readonly flaggedGeneLists: readonly FlaggedGeneList[];
  readonly flaggedGeneDetails: boolean;
}

const SNPEFF_HEADER =
  "# Chromo\tPosition\tReference\tChange\tChange_type\tHomozygous\tQuality\tCoverage\tWarnings\tErrors\tGene_ID\tGene_name\tBio_type\tTrancript_ID\tExon_ID\tExon_Rank\tEffect\tEffect_Impact\tFunctional_Class\told_AA/new_AA\tOld_codon/New_codon\n";

export function buildSnpEffDemo(): DemoBundle {
  const sampleA =
    SNPEFF_HEADER +
    [
      "chr1\t1000\tA\tG\tSNP\tHom\t95.5\t42\t\t\tAT1G00001\tGENE1\tprotein_coding\tAT1G00001.1\tEXON1\t1\tNON_SYNONYMOUS_CODING\tMODERATE\tMISSENSE\tK/E\tAaa/Gaa",
      "chr1\t2000\tC\tT\tSNP\tHom\t88.0\t30\t\t\tAT1G00002\tGENE2\tprotein_coding\tAT1G00002.1\tEXON2\t2\tSTOP_GAINED\tHIGH\tNONSENSE\tQ/*\tCaa/Taa",
      "chr2\t3000\tG\tA\tSNP\tHom\t75.0\t25\t\t\tAT2G00010\tGENE10\tprotein_coding\tAT2G00010.1\tEXON1\t1\tNON_SYNONYMOUS_CODING\tMODERATE\tMISSENSE\tR/Q\tcGa/cAa",
      "chr1\t9001\tA\tT\tSNP\tHom\t10.0\t40\t\t\tAT1G99991\tLOWQUAL\tprotein_coding\tAT1G99991.1\tEXON1\t1\tNON_SYNONYMOUS_CODING\tMODERATE\tMISSENSE\tM/L\tAtg/Ttg",
      "chr1\t9002\tC\tG\tSNP\tHom\t80.0\t3\t\t\tAT1G99992\tLOWCOV\tprotein_coding\tAT1G99992.1\tEXON1\t1\tNON_SYNONYMOUS_CODING\tMODERATE\tMISSENSE\tP/A\tCca/Gca",
      "chr1\t9003\tT\tC\tSNP\tHom\t80.0\t35\t\t\tAT1G99993\tSYN\tprotein_coding\tAT1G99993.1\tEXON1\t1\tSYNONYMOUS_CODING\tLOW\tSILENT\tL/L\tTta/Cta",
    ].join("\n") +
    "\n";

  const sampleB =
    SNPEFF_HEADER +
    [
      "chr1\t2000\tC\tT\tSNP\tHom\t91.0\t28\t\t\tAT1G00002\tGENE2\tprotein_coding\tAT1G00002.1\tEXON2\t2\tSTOP_GAINED\tHIGH\tNONSENSE\tQ/*\tCaa/Taa",
      "chr3\t4500\tG\tT\tSNP\tHet\t65.0\t18\t\t\tAT3G12345\tFLAG1\tprotein_coding\tAT3G12345.1\tEXON3\t3\tNON_SYNONYMOUS_CODING\tMODERATE\tMISSENSE\tV/L\tGtt/Ttt",
      "chr4\t5000\tA\tG\tSNP\tHet\t55.0\t22\t\t\tAT4G00050\tGENE50\tprotein_coding\tAT4G00050.1\tEXON1\t1\tINTERGENIC\tMODIFIER\tNONE\t\t",
    ].join("\n") +
    "\n";

  const sampleC =
    SNPEFF_HEADER +
    [
      "chr1\t1000\tA\tG\tSNP\tHom\t92.0\t38\t\t\tAT1G00001\tGENE1\tprotein_coding\tAT1G00001.1\tEXON1\t1\tNON_SYNONYMOUS_CODING\tMODERATE\tMISSENSE\tK/E\tAaa/Gaa",
      "chr2\t3500\tT\tA\tSNP\tHet\t70.5\t20\t\t\tAT2G00010\tGENE10\tprotein_coding\tAT2G00010.1\tEXON2\t2\tSPLICE_SITE_ACCEPTOR\tHIGH\tNONE\t\t",
    ].join("\n") +
    "\n";

  const sampleD =
    SNPEFF_HEADER +
    [
      "chr3\t4000\tC\tA\tSNP\tHom\t84.0\t33\t\t\tAT3G12345\tFLAG1\tprotein_coding\tAT3G12345.1\tEXON1\t1\tNON_SYNONYMOUS_CODING\tMODERATE\tMISSENSE\tA/D\tgCa/gAa",
      "chr3\t4500\tG\tT\tSNP\tHet\t68.0\t21\t\t\tAT3G12345\tFLAG1\tprotein_coding\tAT3G12345.1\tEXON3\t3\tNON_SYNONYMOUS_CODING\tMODERATE\tMISSENSE\tV/L\tGtt/Ttt",
    ].join("\n") +
    "\n";

  const sampleE =
    SNPEFF_HEADER +
    [
      "chr2\t3800\tC\tG\tSNP\tHom\t79.0\t26\t\t\tAT2G00010\tGENE10\tprotein_coding\tAT2G00010.1\tEXON3\t3\tNON_SYNONYMOUS_CODING\tMODERATE\tMISSENSE\tD/E\tgaC/gaG",
      "chrM\t500\tA\tT\tSNP\tHom\t99.0\t50\t\t\tATMG00001\tMITO1\tprotein_coding\tATMG00001.1\tEXON1\t1\tSTOP_GAINED\tHIGH\tNONSENSE\tK/*\tAaa/Taa",
    ].join("\n") +
    "\n";

  return {
    id: "snpeff",
    label: "SnpEff Multi-Pool Demo (3 pools + Flagged Genes)",
    description:
      "Demonstrates background filtering, within-pool functional siblings/clones, across-pool enriched alleles, and multi-pathway flagged genes.",
    files: [
      { pool: "pool_1", filename: "sample_a.txt", data: enc.encode(sampleA) },
      { pool: "pool_1", filename: "sample_b.txt", data: enc.encode(sampleB) },
      { pool: "pool_2", filename: "sample_c.txt", data: enc.encode(sampleC) },
      { pool: "pool_2", filename: "sample_d.txt", data: enc.encode(sampleD) },
      { pool: "pool_10", filename: "sample_e.txt", data: enc.encode(sampleE) },
    ],
    filterRules: [
      { name: "Minimum Quality", include: { column: COL.qual, ge: 30.0 } },
      { name: "Minimum Coverage", include: { column: COL.cov, gt: 5 } },
      { name: "Exclude Synonymous", exclude: { column: COL.effect, eq: "SYNONYMOUS_CODING" } },
      {
        name: "High or Moderate Impact",
        include: {
          or: [
            { column: COL.effect_impact, eq: "HIGH" },
            { column: COL.effect_impact, eq: "MODERATE" },
          ],
        },
      },
    ],
    selectColumns: [
      COL.chromo,
      COL.pos,
      COL.ref,
      COL.change,
      COL.change_type,
      COL.hh,
      COL.gene_id,
      COL.gene_name,
      COL.transcript_id,
      COL.effect,
      COL.effect_impact,
    ],
    flaggedGeneLists: [
      { name: "Pathway_A", rawEntries: ["AT3G12345", "AT1G00002"] },
      { name: "Pathway_B", rawEntries: ["ATMG00001", "AT3G12345", "AT2G99999.1"] },
    ],
    flaggedGeneDetails: true,
  };
}

export function buildVcfDemo(): DemoBundle {
  const effVcf = [
    "##fileformat=VCFv4.2",
    "##source=synthetic_snpeff_eff_fixture",
    "##contig=<ID=1,length=30427671>",
    "##contig=<ID=chr2,length=19698289>",
    '##INFO=<ID=TYPE,Number=A,Type=String,Description="The type of allele, either snp, mnp, ins, del, or complex.">',
    '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Homozygous variant flag">',
    "##INFO=<ID=EFF,Number=.,Type=String,Description=\"Predicted effects for this variant. Format: 'Effect ( Effect_Impact | Functional_Class | Codon_Change | Amino_Acid_change | Gene_Name | Transcript_BioType | Gene_Coding | Transcript_ID | Exon_Rank )'\">",
    '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">',
    "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tvcf_s1\tvcf_s2",
    "1\t1000\t.\tA\tG\t95.0\tPASS\tTYPE=snp;HOM;EFF=NON_SYNONYMOUS_CODING(MODERATE|MISSENSE|Aaa/Gaa|K/E|GENE1|protein_coding|CODING|AT1G00001.1|1)\tGT\t1/1\t1/1",
    "1\t2500\t.\tC\tT\t88.0\tPASS\tTYPE=snp;HOM;EFF=STOP_GAINED(HIGH|NONSENSE|Caa/Taa|Q/*|GENE2|protein_coding|CODING|AT1G00002.1|2)\tGT\t1/1\t1/1",
    "chr2\t3100\t.\tG\tA\t72.0\tPASS\tTYPE=snp;EFF=NON_SYNONYMOUS_CODING(MODERATE|MISSENSE|cGa/cAa|R/Q|GENE20|protein_coding|CODING|AT2G00020.1|1)\tGT\t0/1\t0/1",
    "chr2\t9900\t.\tT\tC\t60.0\tPASS\tTYPE=snp;HOM;EFF=SYNONYMOUS_CODING(LOW|SILENT|Tta/Cta|L/L|GENE99|protein_coding|CODING|AT2G00099.1|1)\tGT\t1/1\t1/1",
  ].join("\n") + "\n";

  const annVcf = [
    "##fileformat=VCFv4.2",
    "##source=synthetic_snpeff_ann_fixture",
    "##contig=<ID=chr1,length=30427671>",
    "##contig=<ID=chr2,length=19698289>",
    "##contig=<ID=chr3,length=23459830>",
    '##INFO=<ID=VARTYPE,Number=A,Type=String,Description="Variant type">',
    '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Homozygous variant flag">',
    "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Functional annotations: 'Effect | Effect_Impact | Gene_Name | Gene_ID | Transcript_ID | Exon_Rank'\">",
    '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">',
    "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tvcf_s3",
    "chr1\t1000\t.\tA\tG\t91.0\tPASS\tVARTYPE=snp;HOM;ANN=NON_SYNONYMOUS_CODING|MODERATE|GENE1|AT1G00001|AT1G00001.1|1\tGT\t1/1",
    "chr2\t3600\t.\tC\tA\t80.0\tPASS\tVARTYPE=snp;HOM;ANN=STOP_GAINED|HIGH|GENE20|AT2G00020|AT2G00020.2|3\tGT\t1/1",
    "chr3\t5000\t.\tA\tG,T\t77.0\tPASS\tVARTYPE=snp,snp;HOM;ANN=NON_SYNONYMOUS_CODING|MODERATE|GENE30|AT3G00030|AT3G00030.1|1\tGT\t1/2",
  ].join("\n") + "\n";

  return {
    id: "vcf",
    label: "VCF Provenance Demo (EFF + ANN + VCF/VCF.GZ Export)",
    description:
      "Demonstrates EFF & ANN VCF parsing, gene_id derivation, multi-allelic records, and provenance-preserving VCF/VCF.GZ export.",
    files: [
      { pool: "pool_1", filename: "eff_sample.vcf", data: enc.encode(effVcf) },
      { pool: "pool_2", filename: "ann_sample.vcf", data: enc.encode(annVcf) },
    ],
    filterRules: [
      { name: "Exclude Synonymous", exclude: { column: COL.effect, eq: "SYNONYMOUS_CODING" } },
      { name: "Keep SNP Only", include: { column: COL.change_type, eq: "SNP" } },
    ],
    selectColumns: [
      COL.chromo,
      COL.pos,
      COL.ref,
      COL.change,
      COL.change_type,
      COL.hh,
      COL.gene_id,
      COL.gene_name,
      COL.transcript_id,
      COL.exon_rank,
      COL.effect,
      COL.effect_impact,
    ],
    flaggedGeneLists: [],
    flaggedGeneDetails: false,
  };
}
