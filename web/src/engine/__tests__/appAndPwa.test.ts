import fs from "node:fs";
import path from "node:path";
import { gzipSync, zipSync } from "fflate";
import { describe, expect, it } from "vitest";
import { extractLocalBridgeToken } from "../../bridge/localBridge.ts";
import { buildSnpEffDemo, buildVcfDemo } from "../../data/demoDatasets.ts";
import { monitorServiceWorkerUpdates, type SwWorkerLike } from "../../utils/swUpdater.ts";
import {
  APP_VERSION,
  formatBibtexCitation,
  formatPlainCitation,
  releaseTagUrl,
} from "../../utils/citation.ts";
import { analyseVariants } from "../analysis.ts";
import { bgzfEncode } from "../bgzf.ts";
import { COL, DEFAULT_GENE_ID_PATTERN, GENE_ID_PRESETS, normalizeColumns } from "../columns.ts";
import { exportRowsToCsv } from "../csvExporter.ts";
import {
  BooleanFilterTree,
  FilterConfigError,
  FilterEvaluationError,
  serializeRulesToYaml,
  type RuleSpec,
} from "../filterTree.ts";
import {
  buildFlaggedGenesTable,
  exportFlaggedGenesXlsx,
  parseFlaggedGenesXlsx,
} from "../flaggedGenes.ts";
import {
  assertSafeZipArchive,
  compileSafeRegex,
  DEFAULT_LIMITS,
  GuardrailError,
  safeGunzip,
} from "../limits.ts";
import { parseLegacyConfigYaml, runPipeline } from "../pipeline.ts";
import { isSnpEffText, parseSnpEffText } from "../snpeffParser.ts";
import { exportAnalysisToVcf } from "../vcfExporter.ts";
import { exportAnalysisToXlsx } from "../xlsxExporter.ts";

const WEB_ROOT = path.resolve(import.meta.dirname, "../../..");

describe("Demo datasets, YAML/Flagged-Genes round-trips, and PWA security config", () => {
  it("runs bundled SnpEff demo end-to-end with flagged gene details and exports XLSX + CSV", async () => {
    const demo = buildSnpEffDemo();
    const res = runPipeline({
      files: demo.files,
      filterRules: demo.filterRules,
      selectColumns: demo.selectColumns,
      flaggedGeneLists: demo.flaggedGeneLists,
      flaggedGeneDetails: demo.flaggedGeneDetails,
    });

    expect(res.poolDirs).toEqual(["pool_1", "pool_2", "pool_10"]);
    expect(res.analysis.sheetOrder).toEqual([
      "pool_1",
      "pool_2",
      "pool_10",
      "Background",
      "Candidate Functional Sibling/Clone",
      "Candidate Enriched Allele",
      "Flagged Gene",
    ]);
    expect(res.aggregatedAudits).toHaveLength(demo.filterRules.length);
    expect(res.loadedRows.length).toBeGreaterThan(0);

    const flaggedSheet = res.analysis.sheets["Flagged Gene"]!;
    expect(flaggedSheet.columns).toContain("Pathway_A");
    expect(flaggedSheet.columns).toContain("Pathway_B");
    expect(flaggedSheet.rows.length).toBeGreaterThan(0);

    const xlsxBytes = await exportAnalysisToXlsx(res.analysis);
    expect(xlsxBytes.byteLength).toBeGreaterThan(1000);

    const csv = exportRowsToCsv(flaggedSheet.columns, flaggedSheet.rows);
    expect(csv).toContain("Gene_ID");
    expect(csv).toContain("AT3G12345");
  });

  it("runs bundled VCF demo end-to-end and exports provenance-preserving VCF.GZ", () => {
    const demo = buildVcfDemo();
    const res = runPipeline({
      files: demo.files,
      filterRules: demo.filterRules,
      selectColumns: demo.selectColumns,
    });

    expect(res.poolDirs).toEqual(["pool_1", "pool_2"]);
    expect(res.vcfProvenance.map((p) => p.filename)).toEqual(["eff_sample.vcf", "ann_sample.vcf"]);

    const vcfGz = exportAnalysisToVcf(res.analysis, res.vcfProvenance, {
      gzip: true,
      filterNames: demo.filterRules.map((r) => r.name),
    });
    expect(vcfGz[0]).toBe(0x1f);
    expect(vcfGz[1]).toBe(0x8b);
    // Verify BGZF FEXTRA flag (0x04), BC subfield (0x42 0x43), and 28-byte EOF marker
    expect(vcfGz[3] & 0x04).toBe(0x04);
    expect(vcfGz[12]).toBe(0x42); // 'B'
    expect(vcfGz[13]).toBe(0x43); // 'C'
    expect(vcfGz.subarray(vcfGz.byteLength - 28, vcfGz.byteLength - 24)).toEqual(
      new Uint8Array([0x1f, 0x8b, 0x08, 0x04]),
    );
    // Multi-block BGZF (>65,280 bytes) round-trips cleanly through safeGunzip
    const largePayload = new TextEncoder().encode("chr1\t100\t.\tA\tG\n".repeat(6000));
    const bgzfMulti = bgzfEncode(largePayload);
    expect(safeGunzip(bgzfMulti)).toEqual(largePayload);

    const vcfText = new TextDecoder().decode(
      exportAnalysisToVcf(res.analysis, res.vcfProvenance, {
        gzip: false,
        filterNames: demo.filterRules.map((r) => r.name),
      }),
    );
    expect(vcfText).toContain("##fileformat=VCFv4.2");
    expect(vcfText).toContain("##gene_variant_identifier=");
    expect(vcfText).toContain("##INFO=<ID=GVI_POOL");
    expect(vcfText).toContain("vcf_s1");
    expect(vcfText).toContain("vcf_s3");
  });

  it("round-trips complex filter rules through YAML serialization without semantic drift", () => {
    const rules: RuleSpec[] = [
      { name: "Min Quality", include: { column: COL.qual, ge: 30 } },
      {
        name: "Impact OR",
        include: {
          or: [
            { column: COL.effect_impact, eq: "HIGH" },
            {
              and: [
                { column: COL.effect_impact, eq: "MODERATE" },
                { not: { column: COL.effect, startswith: "SYN" } },
              ],
            },
          ],
        },
      },
      { name: "Safe Expr", include: { expr: "Quality >= 40 and not (Coverage < 10)" } },
      { name: "Exclude Low", exclude: { column: COL.effect, matches: "^SYN.*" } },
    ];

    const yamlText = serializeRulesToYaml(rules);
    const parsed = BooleanFilterTree.fromYamlText(yamlText);
    expect(parsed.rules.map((r) => r.spec)).toEqual(rules);
  });

  it("round-trips Flagged Genes .xlsx workbook and neutralizes formula injection", async () => {
    const lists = [
      { name: "Pathway_One", rawEntries: ["AT1G00001", "=CMD|' /C calc'!A0", "at2g00002.1"] },
      { name: "Pathway_Two", rawEntries: ["AT3G12345"] },
    ];
    const bytes = await exportFlaggedGenesXlsx(lists);
    const roundTripped = await parseFlaggedGenesXlsx(bytes);

    expect(roundTripped.map((l) => l.name)).toEqual(["Pathway_One", "Pathway_Two"]);
    expect(roundTripped[0]!.rawEntries[1]!.startsWith("'=")).toBe(true);

    const table = buildFlaggedGenesTable(roundTripped, { details: true });
    expect(table.byGene.has("AT1G00001")).toBe(true);
    expect(table.byGene.has("AT3G12345")).toBe(true);
    expect(table.rejectedByList["Pathway_One"]!.length).toBeGreaterThan(0);
  });

  it("enforces zero-egress CSP, PWA manifest integrity, and zero external URLs in index.html", () => {
    const manifest = JSON.parse(
      fs.readFileSync(path.join(WEB_ROOT, "public/manifest.webmanifest"), "utf-8"),
    ) as Record<string, unknown>;
    expect(manifest.name).toBe("Gene Variant Identifier");
    expect(manifest.display).toBe("standalone");
    expect(Array.isArray(manifest.icons)).toBe(true);

    const headers = fs.readFileSync(path.join(WEB_ROOT, "public/_headers"), "utf-8");
    expect(headers).toContain("connect-src 'none'");
    expect(headers).toContain("! Content-Security-Policy");
    expect(headers).toContain("connect-src 'self'");
    expect(headers).toContain("frame-ancestors 'none'");
    expect(headers).toContain("X-Content-Type-Options: nosniff");
    expect(headers).toContain("Strict-Transport-Security:");

    const nginx = fs.readFileSync(path.join(WEB_ROOT, "deploy/nginx-static.conf"), "utf-8");
    expect(nginx).toContain("limit_req_zone");
    expect(nginx).toContain("connect-src 'none'");
    expect(nginx).toContain("connect-src 'self'");

    const html = fs.readFileSync(path.join(WEB_ROOT, "index.html"), "utf-8");
    expect(html).not.toMatch(/https?:\/\//i);

    for (const icon of ["icon-180.png", "icon-192.png", "icon-512.png"]) {
      const p = path.join(WEB_ROOT, "public", icon);
      expect(fs.existsSync(p)).toBe(true);
      const sig = fs.readFileSync(p).subarray(0, 4);
      expect(Array.from(sig)).toEqual([0x89, 0x50, 0x4e, 0x47]);
    }
  });

  it("blocks structural ReDoS bypasses, zip bombs, YAML alias bombs, and prototype pollution", () => {
    // Structural ReDoS patterns rejected, legitimate default gene ID pattern allowed
    for (const bad of [
      "((a+))+",
      "((?:a+))+",
      "(a{1,10})+",
      "(a|a)+",
      "(a|aa)+",
      ".*.*a",
    ]) {
      expect(() => compileSafeRegex(bad)).toThrow(GuardrailError);
    }
    expect(compileSafeRegex(DEFAULT_GENE_ID_PATTERN, { anchored: true }).test("AT1G00001.1")).toBe(
      true,
    );

    // Chunked gzip zip bomb and .xlsx ZIP bomb aborted
    const big = new Uint8Array(64 * 1024);
    const gz = gzipSync(big);
    expect(() =>
      safeGunzip(gz, { maxCompressedBytes: 1024 * 1024, maxDecompressedBytes: 8 * 1024 }),
    ).toThrow(GuardrailError);

    const zipped = zipSync({ "xl/worksheets/sheet1.xml": big });
    expect(() =>
      assertSafeZipArchive(zipped, {
        maxCompressedBytes: 1024 * 1024,
        maxDecompressedBytes: 8 * 1024,
      }),
    ).toThrow(GuardrailError);

    // YAML alias expansion ("billion laughs") rejected
    const yamlBomb = [
      "a: &a [1, 2, 3, 4, 5]",
      "b: &b [*a, *a, *a, *a, *a]",
      "c: &c [*b, *b, *b, *b, *b]",
      "d: &d [*c, *c, *c, *c, *c]",
      "e: &e [*d, *d, *d, *d, *d]",
      "f: &f [*e, *e, *e, *e, *e]",
      "g: &g [*f, *f, *f, *f, *f]",
    ].join("\n");
    expect(() => BooleanFilterTree.fromYamlText(yamlBomb)).toThrow(GuardrailError);
    expect(() => parseLegacyConfigYaml(yamlBomb)).toThrow(GuardrailError);

    // Prototype pollution and Object.prototype lookups blocked
    expect(normalizeColumns(["__proto__", "toString", "constructor"])).toEqual([null, null, null]);
    expect(isSnpEffText("# Chromo\ttoString\nchr1\tfoo\n")).toBe(true);
    const snpeffParsed = parseSnpEffText("pool_1", "proto.txt", "# Chromo\ttoString\nchr1\tfoo\n");
    expect(snpeffParsed?.rows).toHaveLength(1);
    expect(snpeffParsed?.columns).toEqual(["chromo", "multi_isoform_impacts", "pool", "sample"]);

    const protoTree = new BooleanFilterTree([
      { name: "ProtoLookup", include: { column: "toString", ne: "x" } },
    ]);
    expect(() => protoTree.apply([{ chromo: "chr1", pos: 1 }])).toThrow(FilterEvaluationError);

    const analysis = analyseVariants(
      [
        {
          [COL.chromo]: "chr1",
          [COL.pos]: 100,
          [COL.hh]: "Hom",
          [COL.gene_id]: "AT1G00001",
          [COL.pool]: "pool_1",
          [COL.sample]: "__proto__",
        },
      ],
      [COL.chromo, COL.pos, COL.hh, COL.gene_id, COL.pool, COL.sample],
    );
    expect(analysis.sheets["pool_1"]!.rows[0]!["__proto__"]).toBe(1);
  });

  it("matches Python expr chained comparisons, tuples, scientific notation, and VCF FORMAT alignment", () => {
    const tree = new BooleanFilterTree([
      { name: "Chained", include: { expr: "10 < qual < 50" } },
      { name: "TupleAndSci", include: { expr: "effect in ('HIGH', 'MODERATE') and pos < 1e4 and flag in [-1, 0]" } },
    ]);
    const rows = [
      { qual: 5, effect: "HIGH", pos: 100, flag: -1 },
      { qual: 25, effect: "MODERATE", pos: 500, flag: 0 },
      { qual: 60, effect: "HIGH", pos: 500, flag: 0 },
    ];
    expect(tree.apply(rows)).toEqual([rows[1]]);

    // Reject eq: null matching Python
    expect(() => new BooleanFilterTree([{ name: "NullEq", include: { column: "qual", eq: null } }])).toThrow(
      FilterConfigError,
    );

    // VCF exporter aligns mismatched FORMAT schemas and sanitizes pool/filename metadata
    const enc = new TextEncoder();
    const vcf1 = [
      "##fileformat=VCFv4.2",
      "##contig=<ID=chr1,length=10000>",
      '##INFO=<ID=TYPE,Number=A,Type=String,Description="Type">',
      '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Hom">',
      "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Functional annotations: 'Effect | Effect_Impact | Gene_Name | Gene_ID'\">",
      '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">',
      '##FORMAT=<ID=DP,Number=1,Type=Integer,Description="Depth">',
      "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts1",
      "chr1\t100\t.\tA\tG\t90\tPASS\tTYPE=snp;HOM;ANN=STOP_GAINED|HIGH|G1|AT1G00001\tGT:DP\t1/1:35",
    ].join("\n");
    const vcf2 = [
      "##fileformat=VCFv4.2",
      "##contig=<ID=chr1,length=10000>",
      '##INFO=<ID=TYPE,Number=A,Type=String,Description="Different desc">',
      '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Hom">',
      "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Functional annotations: 'Effect | Effect_Impact | Gene_Name | Gene_ID'\">",
      '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">',
      "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts2",
      "chr1\t100\t.\tA\tG\t90\tPASS\tTYPE=snp;HOM;ANN=STOP_GAINED|HIGH|G1|AT1G00001\tGT\t1/1",
    ].join("\n");
    const res = runPipeline({
      files: [
        { pool: 'pool_1\nINJECT="bad"', filename: "a.vcf", data: enc.encode(vcf1) },
        { pool: "pool_2;evil=1", filename: "b.vcf", data: enc.encode(vcf2) },
      ],
      limits: DEFAULT_LIMITS,
    });
    const outText = new TextDecoder().decode(
      exportAnalysisToVcf(res.analysis, res.vcfProvenance, { filterNames: ['rule"1\nline2'] }),
    );
    // Header ID deduplication: only ONE ##INFO=<ID=TYPE,...>
    expect(outText.match(/##INFO=<ID=TYPE,/g)?.length).toBe(1);
    // Header newline/quote injection neutralized
    expect(outText).not.toContain('INJECT="bad"');
    // FORMAT aligned to GT:DP and sample s2 padded with '.' for DP
    const dataLine = outText.split("\n").find((l) => l.startsWith("chr1\t100\t"))!;
    const cols = dataLine.split("\t");
    expect(cols[8]).toBe("GT:DP");
    expect(cols[9]).toBe("1/1:35");
    expect(cols[10]).toBe("1/1:.");
    // GVI_POOL sanitized against ';' and '=' injection
    expect(cols[7]).not.toContain(";evil=1");
  });

  it("activates local gvi-serve bridge strictly on loopback hosts with a valid session token", () => {
    const validToken = "a".repeat(32);
    expect(extractLocalBridgeToken("127.0.0.1", `#token=${validToken}`)).toBe(validToken);
    expect(extractLocalBridgeToken("localhost", `#token=${validToken}`)).toBe(validToken);

    // Must remain dormant on every non-loopback origin or short/missing token
    expect(extractLocalBridgeToken("example.org", `#token=${validToken}`)).toBeNull();
    expect(extractLocalBridgeToken("cp-bioinfo.github.io", `#token=${validToken}`)).toBeNull();
    expect(extractLocalBridgeToken("127.0.0.1.evil.test", `#token=${validToken}`)).toBeNull();
    expect(extractLocalBridgeToken("0.0.0.0", `#token=${validToken}`)).toBeNull();
    expect(extractLocalBridgeToken("127.0.0.1", "#token=short")).toBeNull();
    expect(extractLocalBridgeToken("127.0.0.1", "")).toBeNull();
  });

  it("parses YAML 1.1 yes/no booleans and synthesizes missing ##contig headers on VCF export", () => {
    const cfgYes = parseLegacyConfigYaml("Flagged Genes Details: yes\nSelect Columns: [chromo, pos]\n");
    expect(cfgYes.flaggedGenesDetails).toBe(true);
    const cfgNo = parseLegacyConfigYaml("Flagged Genes Details: no\n");
    expect(cfgNo.flaggedGenesDetails).toBe(false);

    const enc = new TextEncoder();
    const contiglessVcf = [
      "##fileformat=VCFv4.2",
      '##INFO=<ID=VARTYPE,Number=A,Type=String,Description="Variant type">',
      '##INFO=<ID=HOM,Number=0,Type=Flag,Description="Hom">',
      "##INFO=<ID=ANN,Number=.,Type=String,Description=\"Functional annotations: 'Effect | Effect_Impact | Gene_Name | Gene_ID'\">",
      '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">',
      "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\ts1",
      "2\t500\t.\tC\tT\t90\tPASS\tVARTYPE=SNP;HOM;ANN=STOP_GAINED|HIGH|G2|AT2G00002\tGT\t1/1",
      "1\t100\t.\tG\tA\t95\tPASS\tVARTYPE=SNP;HOM;ANN=STOP_GAINED|HIGH|G1|AT1G00001\tGT\t1/1",
    ].join("\n");
    const res = runPipeline({
      files: [{ pool: "pool_1", filename: "s1.vcf", data: enc.encode(contiglessVcf) }],
      limits: DEFAULT_LIMITS,
    });
    const outText = new TextDecoder().decode(exportAnalysisToVcf(res.analysis, res.vcfProvenance));
    expect(outText).toContain("##contig=<ID=chr1>");
    expect(outText).toContain("##contig=<ID=chr2>");
    const dataLines = outText.split("\n").filter((l) => l && !l.startsWith("#"));
    expect(dataLines[0]!.startsWith("chr1\t100\t")).toBe(true);
    expect(dataLines[1]!.startsWith("chr2\t500\t")).toBe(true);
  });

  it("produces strictly identical row order regardless of OS/input row ordering", () => {
    const cols = [COL.chromo, COL.pos, COL.ref, COL.change, COL.hh, COL.gene_id, COL.effect, COL.pool, COL.sample];
    const rows = [
      { [COL.chromo]: "chr1", [COL.pos]: 1000, [COL.ref]: "C", [COL.change]: "T", [COL.hh]: "Hom", [COL.gene_id]: "AT1G00001", [COL.effect]: "STOP_GAINED", [COL.pool]: "Pool B", [COL.sample]: "LC23" },
      { [COL.chromo]: "chr1", [COL.pos]: 1000, [COL.ref]: "C", [COL.change]: "T", [COL.hh]: "Hom", [COL.gene_id]: "AT1G00001", [COL.effect]: "STOP_GAINED", [COL.pool]: "Pool B", [COL.sample]: "LC21" },
      { [COL.chromo]: "chr1", [COL.pos]: 1000, [COL.ref]: "C", [COL.change]: "T", [COL.hh]: "Hom", [COL.gene_id]: "AT1G00001", [COL.effect]: "STOP_GAINED", [COL.pool]: "Pool A", [COL.sample]: "LC10" },
    ];
    const a = analyseVariants(rows, cols);
    const b = analyseVariants([...rows].reverse(), cols);
    expect(a.sheetOrder).toEqual(b.sheetOrder);
    for (const s of a.sheetOrder) {
      expect(a.sheets[s]!.rows).toEqual(b.sheets[s]!.rows);
    }
    expect(a.sheets["Background"]!.rows.map((r) => [r[COL.pool], r[COL.sample]])).toEqual([
      ["Pool A", "LC10"],
      ["Pool B", "LC21"],
      ["Pool B", "LC23"],
    ]);
  });

  it("handles Service Worker SKIP_WAITING updates cleanly without reloading before user confirmation", async () => {
    const swText = fs.readFileSync(path.join(WEB_ROOT, "public/sw.js"), "utf-8");
    expect(swText).toContain("SKIP_WAITING");
    expect(swText).toContain("self.skipWaiting()");

    const posted: unknown[] = [];
    const listeners: {
      stateChange?: () => void;
      updateFound?: () => void;
      controllerChange?: () => void;
    } = {};
    let reloaded = false;

    const installingWorker: SwWorkerLike = {
      state: "installing",
      postMessage: (m) => posted.push(m),
      addEventListener: (_t, cb) => {
        listeners.stateChange = cb;
      },
    };
    const waitingWorker: SwWorkerLike = {
      state: "installed",
      postMessage: (m) => posted.push(m),
      addEventListener: () => {},
    };

    const fakeReg = {
      waiting: null as SwWorkerLike | null,
      installing: installingWorker,
      addEventListener: (_t: "updatefound", cb: () => void) => {
        listeners.updateFound = cb;
      },
      removeEventListener: () => {},
    };

    const fakeContainer = {
      controller: {},
      register: async () => fakeReg,
      addEventListener: (_t: "controllerchange", cb: () => void) => {
        listeners.controllerChange = cb;
      },
    };

    let applyFn: (() => void) | null = null;
    const dispose = monitorServiceWorkerUpdates(
      fakeContainer,
      "./sw.js",
      (apply) => {
        applyFn = apply;
      },
      () => {
        reloaded = true;
      },
    );

    await Promise.resolve();
    await Promise.resolve();
    expect(applyFn).toBeNull();

    // Simulate new SW finishing install in the background while user works
    fakeReg.waiting = waitingWorker;
    listeners.updateFound?.();
    Object.assign(installingWorker, { state: "installed" });
    listeners.stateChange?.();

    expect(applyFn).not.toBeNull();
    expect(reloaded).toBe(false);
    expect(posted).toEqual([]);

    // Clicking Update & Reload sends SKIP_WAITING, then reloads on controllerchange
    applyFn!();
    expect(posted).toEqual([{ type: "SKIP_WAITING" }]);
    expect(reloaded).toBe(false);

    listeners.controllerChange?.();
    expect(reloaded).toBe(true);
    dispose();
  });

  it("GVI-404: validates mouse and major model-organism gene ID presets and versioned citations", () => {
    const samplesByPreset: Record<string, { valid: string; invalid: string }> = {
      arabidopsis: { valid: "AT1G28320", invalid: "ENSMUSG00000025902" },
      mouse_ensembl: { valid: "ENSMUSG00000025902", invalid: "ENSG00000139618" },
      mouse_mgi: { valid: "MGI:1915571", invalid: "AT1G28320" },
      ensembl: { valid: "ENSDARG00000052095", invalid: "NOT_A_GENE" },
      hgnc: { valid: "BRCA2", invalid: "MGI:1234" },
      drosophila: { valid: "FBgn0000008", invalid: "WBGene00000001" },
      celegans: { valid: "WBGene00000001", invalid: "FBgn0000008" },
      yeast: { valid: "YAL001C", invalid: "AT1G28320" },
      zebrafish: { valid: "ZDB-GENE-990415-8", invalid: "FBgn0000008" },
    };

    for (const preset of GENE_ID_PRESETS) {
      if (!preset.pattern) continue;
      const re = compileSafeRegex(preset.pattern, { anchored: true });
      const sample = samplesByPreset[preset.id];
      expect(sample, `Missing test case for preset ${preset.id}`).toBeDefined();
      const tbl = buildFlaggedGenesTable(
        [{ name: "TestList", rawEntries: [sample.valid, sample.invalid] }],
        { geneIdPattern: preset.pattern },
      );
      expect(re.test(sample.valid.toUpperCase())).toBe(true);
      expect(tbl.byGene.has(sample.valid.toUpperCase())).toBe(true);
      expect(tbl.rejectedByList["TestList"]).toContain(sample.invalid);
    }

    const pkg = JSON.parse(fs.readFileSync(path.join(WEB_ROOT, "package.json"), "utf-8")) as {
      version: string;
    };
    expect(APP_VERSION).toBe(pkg.version);
    expect(formatPlainCitation(pkg.version)).toContain(`(v${pkg.version})`);
    expect(formatPlainCitation(pkg.version)).toContain(releaseTagUrl(pkg.version));
    expect(formatBibtexCitation(pkg.version)).toContain(`version = {v${pkg.version}}`);
    expect(formatBibtexCitation(pkg.version)).toContain(`releases/tag/v${pkg.version}`);
  });
});
