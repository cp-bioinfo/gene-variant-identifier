import { gzipSync } from "fflate";
import { describe, expect, it } from "vitest";
import { COL, type VariantRow } from "../columns.ts";
import {
  BooleanFilterTree,
  FilterConfigError,
  FilterEvaluationError,
} from "../filterTree.ts";
import { compileSafeRegex, DEFAULT_LIMITS, GuardrailError, safeGunzip } from "../limits.ts";
import { runPipeline } from "../pipeline.ts";
import { exportAnalysisToVcf } from "../vcfExporter.ts";
import { parseVcfText } from "../vcfParser.ts";

const SAMPLE_ROWS: VariantRow[] = [
  { qual: 10.0, cov: 3, effect: "SYNONYMOUS_CODING", gene_id: "AT1G00001" },
  { qual: 30.0, cov: 6, effect: "NON_SYNONYMOUS_CODING", gene_id: "AT1G00002" },
  { qual: 50.0, cov: 20, effect: "STOP_GAINED", gene_id: "AT2G00003" },
  { qual: 80.0, cov: 40, effect: "SPLICE_SITE_ACCEPTOR", gene_id: "ATMG00004" },
];

describe("Filter tree parity, AST expr safety, and security guardrails", () => {
  it("evaluates compound exclude (De Morgan), not, missing values, and audit stats", () => {
    const tree = new BooleanFilterTree([
      {
        name: "exclude_or",
        exclude: {
          or: [
            { column: "cov", eq: 3 },
            { column: "cov", eq: 6 },
          ],
        },
      },
      {
        name: "include_not",
        include: { not: { column: "gene_id", startswith: "ATMG" } },
      },
    ]);
    const res = tree.applyWithAudit(SAMPLE_ROWS);
    expect(res.rows.map((r) => r.gene_id)).toEqual(["AT2G00003"]);
    expect(res.audits).toEqual([
      { name: "exclude_or", before: 4, after: 2, dropped: 2 },
      { name: "include_not", before: 2, after: 1, dropped: 1 },
    ]);

    // Missing values: NaN/null evaluate false BEFORE negation, so `ne` and `exclude` keep missing rows
    const withMissing: VariantRow[] = [
      { qual: null, effect: null, gene_id: "G1" },
      { qual: 50, effect: "SYNONYMOUS_CODING", gene_id: "G2" },
    ];
    const excTree = new BooleanFilterTree([
      { name: "drop_syn", exclude: { column: "effect", startswith: "SYN" } },
    ]);
    expect(excTree.apply(withMissing).map((r) => r.gene_id)).toEqual(["G1"]);
  });

  it("evaluates safe AST expr rules and blocks unsafe code execution attempts", () => {
    const tree = new BooleanFilterTree([
      { name: "qual_cov", include: { expr: "qual >= 30.0 and cov > 5" } },
      { name: "drop_coding", exclude: { expr: "effect.str.endswith('CODING')" } },
    ]);
    expect(tree.apply(SAMPLE_ROWS).map((r) => r.gene_id)).toEqual(["AT2G00003", "ATMG00004"]);

    const missingColTree = new BooleanFilterTree([
      { name: "missing_col_rule", include: { expr: "nonexistent > 1" } },
    ]);
    expect(() => missingColTree.apply(SAMPLE_ROWS)).toThrow(FilterEvaluationError);

    for (const unsafe of [
      "cov > @threshold",
      "__import__('os').system('id')",
      "open('/etc/passwd')",
      "qual >= 30; cov > 5",
      "effect.to_csv('x.csv')",
      "eval('1+1')",
    ]) {
      expect(
        () => new BooleanFilterTree([{ name: "unsafe", include: { expr: unsafe } }]),
      ).toThrow(FilterConfigError);
    }
  });

  it("blocks ReDoS nested quantifiers and excessive regex lengths", () => {
    expect(() => compileSafeRegex("(a+)+$")).toThrow(GuardrailError);
    expect(() => compileSafeRegex("a".repeat(300))).toThrow(GuardrailError);
    expect(compileSafeRegex("^AT[1-5]G\\d{5}$").test("AT1G00001")).toBe(true);
  });

  it("blocks gzip zip bombs exceeding maxDecompressedBytes", () => {
    // 512 KiB of zeros compresses to < 1 KiB
    const bomb = gzipSync(new Uint8Array(512 * 1024));
    expect(bomb.byteLength).toBeLessThan(2048);
    expect(() =>
      safeGunzip(bomb, { maxCompressedBytes: 1024 * 1024, maxDecompressedBytes: 64 * 1024 }),
    ).toThrow(GuardrailError);
  });

  it("blocks excessive multi-allelic x sample VCF expansion and SnpEff TXT VCF export", () => {
    const hugeAlts = Array.from({ length: 50 }, () => "G").join(",");
    const samples = Array.from({ length: 10 }, (_, i) => `s${i}`).join("\t");
    const gtCols = Array.from({ length: 10 }, () => "1/1").join("\t");
    const vcf = [
      "##fileformat=VCFv4.2",
      '##INFO=<ID=TYPE,Number=A,Type=String,Description="Type">',
      '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Hom">',
      "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Annotations: 'Effect | Gene_ID'\">",
      '##FORMAT=<ID=GT,Number=1,Type=String,Description="GT">',
      `#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\t${samples}`,
      `chr1\t100\t.\tA\t${hugeAlts}\t90\tPASS\tTYPE=snp;HOM;ANN=STOP_GAINED|AT1G00001\tGT\t${gtCols}`,
    ].join("\n");

    expect(() =>
      parseVcfText("pool_1", "huge.vcf", vcf, {
        limits: {
          ...DEFAULT_LIMITS,
          maxCompressedBytes: 10_000_000,
          maxDecompressedBytes: 10_000_000,
          maxTotalRows: 100_000,
          maxRecordExpansion: 100, // 50 alts x 10 samples = 500 > 100
          maxRegexLength: 256,
        },
      }),
    ).toThrow(GuardrailError);

    expect(() =>
      exportAnalysisToVcf(
        { sheetOrder: [], sheets: {}, enriched: { columns: [], rows: [] } },
        [],
      ),
    ).toThrow(/VCF export requires VCF inputs/);
  });

  it("analyzes 50,000 synthetic multi-pool variants well within interactive latency budget (GVI-209)", () => {
    const header =
      "# Chromo\tPosition\tReference\tChange\tChange_type\tHomozygous\tQuality\tCoverage\tGene_ID\tEffect\tEffect_Impact\n";
    const encoder = new TextEncoder();
    const files = [];

    for (let p = 1; p <= 4; p++) {
      for (let s = 1; s <= 2; s++) {
        const lines: string[] = [header];
        for (let i = 0; i < 6250; i++) {
          const chrom = `chr${(i % 5) + 1}`;
          const pos = 1000 + i * 10 + (p === 1 && i < 100 ? 0 : p);
          const hh = i % 3 === 0 ? "Het" : "Hom";
          const gene = `AT${(i % 5) + 1}G${String(i % 2000).padStart(5, "0")}`;
          const effect = i % 5 === 0 ? "SYNONYMOUS_CODING" : "NON_SYNONYMOUS_CODING";
          const impact = i % 5 === 0 ? "LOW" : "MODERATE";
          lines.push(`${chrom}\t${pos}\tA\tG\tSNP\t${hh}\t85.0\t30\t${gene}\t${effect}\t${impact}\n`);
        }
        files.push({
          pool: `pool_${p}`,
          filename: `p${p}_s${s}.txt`,
          data: encoder.encode(lines.join("")),
        });
      }
    }

    const res = runPipeline({
      files,
      filterRules: [
        { name: "Drop Synonymous", exclude: { column: COL.effect, eq: "SYNONYMOUS_CODING" } },
      ],
      selectColumns: [COL.chromo, COL.pos, COL.ref, COL.change, COL.hh, COL.gene_id, COL.effect],
    });

    expect(res.totalInputRows).toBe(50_000);
    expect(res.loadedRows.length).toBe(40_000);
    expect(res.elapsedMs).toBeLessThan(5000);
  });
});
