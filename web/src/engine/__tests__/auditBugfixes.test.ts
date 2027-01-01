import ExcelJS from "exceljs";
import { describe, expect, it } from "vitest";
import { analyseVariants, canonicalAltAllele } from "../analysis.ts";
import { COL, type VariantRow } from "../columns.ts";
import { BooleanFilterTree } from "../filterTree.ts";
import { parseSnpEffText } from "../snpeffParser.ts";
import { exportAnalysisToVcf } from "../vcfExporter.ts";
import { parseVcfText } from "../vcfParser.ts";
import { exportAnalysisToXlsx } from "../xlsxExporter.ts";

describe("Audit correctness parity fixes (GVI-301..GVI-307)", () => {
  it("GVI-301: distinguishes distinct alleles at same coordinate while canonicalizing IUPAC het SNVs", () => {
    expect(canonicalAltAllele("G", "R")).toBe("A");
    expect(canonicalAltAllele("C", "Y")).toBe("T");
    expect(canonicalAltAllele("A", "G")).toBe("G");

    const cols = [COL.chromo, COL.pos, COL.ref, COL.change, COL.hh, COL.gene_id, COL.pool, COL.sample];
    const rows: VariantRow[] = [
      // Distinct alt alleles at same position -> NOT background
      { chromo: "chr1", pos: 100, ref: "C", change: "T", hh: "Hom", gene_id: "AT1G00001", pool: "p1", sample: "s1" },
      { chromo: "chr1", pos: 100, ref: "C", change: "A", hh: "Hom", gene_id: "AT1G00001", pool: "p2", sample: "s2" },
      // Same allele encoded as IUPAC het Y vs hom T across pools -> IS background
      { chromo: "chr2", pos: 200, ref: "C", change: "Y", hh: "Het", gene_id: "AT2G00001", pool: "p1", sample: "s1" },
      { chromo: "chr2", pos: 200, ref: "C", change: "T", hh: "Hom", gene_id: "AT2G00001", pool: "p2", sample: "s2" },
    ];

    const out = analyseVariants(rows, cols);
    const chr1Rows = out.enriched.rows.filter((r) => r[COL.chromo] === "chr1");
    const chr2Rows = out.enriched.rows.filter((r) => r[COL.chromo] === "chr2");
    expect(chr1Rows.every((r) => r[COL.background] === 0)).toBe(true);
    expect(chr2Rows.every((r) => r[COL.background] === 1)).toBe(true);
  });

  it("GVI-302: excludes background rows from cand_gene and cand_gene_hom_ratio", () => {
    const cols = [COL.chromo, COL.pos, COL.ref, COL.change, COL.hh, COL.gene_id, COL.pool, COL.sample];
    const rows: VariantRow[] = [
      // Background SNP shared by p1 and p2 in AT1G10000
      { chromo: "chr1", pos: 1000, ref: "G", change: "A", hh: "Hom", gene_id: "AT1G10000", pool: "p1", sample: "s1" },
      { chromo: "chr1", pos: 1000, ref: "G", change: "A", hh: "Hom", gene_id: "AT1G10000", pool: "p2", sample: "s2" },
      // Single novel Het hit in AT1G10000 -> should NOT be cand_gene > 0!
      { chromo: "chr1", pos: 1200, ref: "C", change: "T", hh: "Het", gene_id: "AT1G10000", pool: "p1", sample: "s3" },
      // Genuine 2-sample non-background gene AT2G20000 (1 Hom, 1 Het -> 50%)
      { chromo: "chr2", pos: 2000, ref: "C", change: "T", hh: "Hom", gene_id: "AT2G20000", pool: "p1", sample: "s1" },
      { chromo: "chr2", pos: 2100, ref: "G", change: "A", hh: "Het", gene_id: "AT2G20000", pool: "p2", sample: "s2" },
    ];

    const out = analyseVariants(rows, cols);
    const at1Novel = out.enriched.rows.find((r) => r[COL.pos] === 1200)!;
    const at1Bg = out.enriched.rows.filter((r) => r[COL.pos] === 1000);
    expect(at1Novel[COL.cand_gene]).toBe(0);
    expect(at1Novel[COL.cand_gene_hom_ratio]).toBe(0);
    expect(at1Bg.every((r) => r[COL.cand_gene] === 0)).toBe(true);

    const at2Rows = out.enriched.rows.filter((r) => r[COL.gene_id] === "AT2G20000");
    expect(at2Rows.every((r) => r[COL.cand_gene] === 1)).toBe(true);
    expect(at2Rows.every((r) => r[COL.cand_gene_hom_ratio] === 0.5)).toBe(true);
  });

  it("GVI-303 & GVI-304: reads per-sample FORMAT/GT zygosity and selects highest-impact EFF/ANN", () => {
    const vcf = [
      "##fileformat=VCFv4.2",
      "##contig=<ID=chr1,length=10000>",
      '##INFO=<ID=VARTYPE,Number=1,Type=String,Description="Variant type">',
      '##INFO=<ID=ANN,Number=.,Type=String,Description="Functional annotations: \'Allele | Effect | Effect_Impact | Gene_Name | Gene_ID | Feature_Type | Feature_ID\'">',
      '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">',
      "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts_ref\ts_het\ts_hom\ts_miss",
      "chr1\t500\t.\tC\tT\t99\tPASS\tVARTYPE=SNP;ANN=T|intron_variant|MODIFIER|G1|AT1G00001|transcript|AT1G00001.1,T|stop_gained|HIGH|G1|AT1G00001|transcript|AT1G00001.2\tGT\t0/0\t0|1\t1/1\t./.",
    ].join("\n");

    const parsed = parseVcfText("pool_1", "multi.vcf", vcf);
    expect(parsed).not.toBeNull();
    expect(parsed!.rows.map((r) => [r[COL.sample], r[COL.hh], r[COL.effect_impact], r[COL.effect]])).toEqual([
      ["s_het", "Het", "HIGH", "stop_gained"],
      ["s_hom", "Hom", "HIGH", "stop_gained"],
    ]);
  });

  it("GVI-305: encodes mutually exclusive highlight precedence formulas in XLSX export", async () => {
    const cols = [COL.chromo, COL.pos, COL.ref, COL.change, COL.hh, COL.gene_id, COL.pool, COL.sample];
    const rows: VariantRow[] = [
      { chromo: "chr1", pos: 100, ref: "C", change: "T", hh: "Hom", gene_id: "AT1G00001", pool: "p1", sample: "s1" },
      { chromo: "chr1", pos: 100, ref: "C", change: "T", hh: "Hom", gene_id: "AT1G00001", pool: "p2", sample: "s2" },
    ];
    const analysis = analyseVariants(rows, cols);
    const bytes = await exportAnalysisToXlsx(analysis);
    const wb = new ExcelJS.Workbook();
    await wb.xlsx.load(bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer);
    const ws = wb.getWorksheet("p1")!;
    // @ts-expect-error ExcelJS internal conditionalFormattings array
    const cfs = ws.conditionalFormattings as Array<{ rules: Array<{ formulae: string[] }> }>;
    const formulas = cfs.flatMap((cf) => cf.rules.map((r) => r.formulae[0]));
    expect(formulas.length).toBe(3);
    expect(formulas[0]).toMatch(/^\$[A-Z]+2>0$/);
    expect(formulas[1]).toContain("<=0");
    expect(formulas[2]).toMatch(/AND\(\$[A-Z]+2<=0,\$[A-Z]+2<=0,\$[A-Z]+2>0\)/);
  });

  it("GVI-306: excludes missing values under ne operator (three-valued NA semantics)", () => {
    const tree = new BooleanFilterTree([
      { name: "not_syn", include: { column: "effect", ne: "SYNONYMOUS_CODING" } },
    ]);
    const out = tree.apply([
      { effect: "NON_SYNONYMOUS_CODING" },
      { effect: "SYNONYMOUS_CODING" },
      { effect: null },
    ]);
    expect(out.map((r) => r.effect)).toEqual(["NON_SYNONYMOUS_CODING"]);

    const numTree = new BooleanFilterTree([
      { name: "not_one", include: { column: "f", ne: 1 } },
    ]);
    const numOut = numTree.apply([{ f: 1 }, { f: Number.NaN }, { f: null }, { f: 2 }]);
    expect(numOut.map((r) => r.f)).toEqual([2]);
  });

  it("GVI-307: preserves rows with null categorical values in pool pivot tables", () => {
    const cols = [COL.chromo, COL.pos, COL.ref, COL.change, COL.hh, COL.gene_id, COL.pool, COL.sample];
    const rows: VariantRow[] = [
      { chromo: "chr1", pos: 100, ref: "C", change: "T", hh: null, gene_id: "AT1G00001", pool: "p1", sample: "s1" },
      { chromo: "chr1", pos: 200, ref: "G", change: "A", hh: "Hom", gene_id: "AT1G00002", pool: "p1", sample: "s1" },
    ];
    const out = analyseVariants(rows, cols);
    expect(out.sheets["p1"].rows.length).toBe(2);
  });

  it("GVI-402: surfaces Y/N Multiple Isoform Impacts across VCF, SnpEff TXT, and VCF export", () => {
    const vcf = [
      "##fileformat=VCFv4.2",
      "##contig=<ID=chr1,length=10000>",
      '##INFO=<ID=VARTYPE,Number=1,Type=String,Description="Variant type">',
      '##INFO=<ID=ANN,Number=.,Type=String,Description="Functional annotations: \'Allele | Effect | Effect_Impact | Gene_ID\'">',
      '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">',
      "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts1",
      "chr1\t100\t.\tA\tG\t90\tPASS\tVARTYPE=SNP;ANN=G|UPSTREAM|MODIFIER|AT1G00001,G|STOP_GAINED|HIGH|AT1G00001\tGT\t1/1",
      "chr1\t200\t.\tC\tT\t90\tPASS\tVARTYPE=SNP;ANN=T|MISSENSE|MODERATE|AT1G00002,T|MISSENSE|MODERATE|AT1G00002\tGT\t1/1",
      "chr1\t300\t.\tG\tA\t90\tPASS\tVARTYPE=SNP;ANN=A|MISSENSE|MODERATE|AT1G00003\tGT\t1/1",
    ].join("\n");

    const parsed = parseVcfText("pool_1", "iso.vcf", vcf, {
      select: [COL.chromo, COL.pos, COL.ref, COL.change, COL.hh, COL.gene_id, COL.effect],
    });
    expect(parsed).not.toBeNull();
    expect(parsed!.columns).toContain(COL.multi_isoform_impacts);
    expect(parsed!.rows.map((r) => [r[COL.pos], r[COL.multi_isoform_impacts]])).toEqual([
      [100, "Y"],
      [200, "N"],
      [300, "N"],
    ]);

    const analysis = analyseVariants(parsed!.rows, parsed!.columns);
    const vcfOut = new TextDecoder().decode(
      exportAnalysisToVcf(analysis, [parsed!.provenance], { gzip: false }),
    );
    expect(vcfOut).toContain("##INFO=<ID=GVI_MULTI_ISOFORM_IMPACT,");
    expect(vcfOut).toContain("GVI_MULTI_ISOFORM_IMPACT=Y");
    expect(vcfOut).toContain("GVI_MULTI_ISOFORM_IMPACT=N");

    const snpeff = [
      "# Chromo\tPosition\tReference\tChange\tHomozygous\tGene_ID\tEffect\tEffect_Impact",
      "chr1\t100\tA\tG\tHom\tAT1G00001\tSTOP_GAINED\tHIGH",
      "chr1\t100\tA\tG\tHom\tAT1G00001\tINTRON\tMODIFIER",
      "chr1\t200\tC\tT\tHom\tAT1G00002\tNON_SYNONYMOUS_CODING\tMODERATE",
    ].join("\n");
    const parsedTxt = parseSnpEffText("pool_1", "iso.snpeff", snpeff, {
      select: [COL.chromo, COL.pos, COL.ref, COL.change, COL.hh, COL.gene_id, COL.effect],
    });
    expect(parsedTxt).not.toBeNull();
    expect(parsedTxt!.columns).toContain(COL.multi_isoform_impacts);
    expect(parsedTxt!.rows.map((r) => [r[COL.pos], r[COL.multi_isoform_impacts]])).toEqual([
      [100, "Y"],
      [100, "Y"],
      [200, "N"],
    ]);
  });
});
