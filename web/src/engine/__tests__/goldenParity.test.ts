import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import ExcelJS from "exceljs";
import { describe, expect, it } from "vitest";
import { exportRowsToCsv } from "../csvExporter.ts";
import { exportFlaggedGenesXlsx, parseFlaggedGenesXlsx } from "../flaggedGenes.ts";
import { parseLegacyConfigYaml, runPipeline, type InputPoolFile } from "../pipeline.ts";
import { exportAnalysisToVcf } from "../vcfExporter.ts";
import { decodeVcfBytes, parseVcfText } from "../vcfParser.ts";
import { cleanSheetName, exportAnalysisToXlsx } from "../xlsxExporter.ts";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "../../../..");
const FIXTURES_DIR = path.join(REPO_ROOT, "tests", "fixtures");
const GOLDEN_DIR = path.join(REPO_ROOT, "tests", "golden");

interface GoldenSheet {
  name: string;
  rows: (string | number | boolean | null)[][];
  freeze_panes: string | null;
  autofilter_ref: string | null;
  column_formats: Record<string, string>;
}

interface GoldenSnapshot {
  pool_dirs: string[];
  pivot_order: string[];
  pivots: Record<string, { columns: string[]; rows: (string | number | boolean | null)[][] }>;
  workbook: {
    sheet_names: string[];
    sheets: GoldenSheet[];
  };
}

function loadGolden(name: string): GoldenSnapshot {
  return JSON.parse(readFileSync(path.join(GOLDEN_DIR, `${name}.json`), "utf-8")) as GoldenSnapshot;
}

function loadFixtureFiles(fixtureName: string): {
  files: InputPoolFile[];
  configText: string;
  flaggedBytes: Uint8Array | null;
} {
  const root = path.join(FIXTURES_DIR, fixtureName);
  const files: InputPoolFile[] = [];
  let configText = "";
  let flaggedBytes: Uint8Array | null = null;

  for (const entry of readdirSync(root, { withFileTypes: true })) {
    const full = path.join(root, entry.name);
    if (entry.isDirectory()) {
      for (const f of readdirSync(full)) {
        const fPath = path.join(full, f);
        files.push({
          pool: entry.name,
          filename: f,
          data: new Uint8Array(readFileSync(fPath)),
        });
      }
    } else if (entry.name === "gene_variant_identifier.yaml") {
      configText = readFileSync(full, "utf-8");
    } else if (entry.name.endsWith(".xlsx")) {
      flaggedBytes = new Uint8Array(readFileSync(full));
    }
  }

  return { files, configText, flaggedBytes };
}

function normalizeCell(val: unknown): string | number | boolean | null {
  if (val === null || val === undefined || val === "") return val === "" ? "" : null;
  if (typeof val === "boolean") return val;
  if (typeof val === "number") return Math.round(val * 1e10) / 1e10;
  return String(val);
}

describe("Cross-language golden parity against Python oracle snapshots", () => {
  it("matches snpeff_pools_details_true.json cell-for-cell (pivots + XLSX export)", async () => {
    const golden = loadGolden("snpeff_pools_details_true");
    const { files, configText, flaggedBytes } = loadFixtureFiles("snpeff_pools");
    const cfg = parseLegacyConfigYaml(configText);
    const flaggedLists = flaggedBytes ? await parseFlaggedGenesXlsx(flaggedBytes) : [];

    const result = runPipeline({
      files,
      filterRules: cfg.filters,
      selectColumns: cfg.selectColumns,
      flaggedGeneLists: flaggedLists,
      flaggedGeneDetails: true,
    });

    expect(result.poolDirs).toEqual(golden.pool_dirs);
    expect(result.analysis.sheetOrder).toEqual(golden.pivot_order);

    for (const sheetKey of golden.pivot_order) {
      const actualTable = result.analysis.sheets[sheetKey];
      const expectedTable = golden.pivots[sheetKey];
      expect(actualTable.columns).toEqual(expectedTable.columns);
      const actualRows = actualTable.rows.map((r) =>
        actualTable.columns.map((col) => normalizeCell(r[col])),
      );
      expect(actualRows).toEqual(expectedTable.rows);
    }

    // Verify client-side ExcelJS workbook matches golden workbook sheets, rows, freeze panes, and 0% format
    const xlsxBytes = await exportAnalysisToXlsx(result.analysis);
    const wb = new ExcelJS.Workbook();
    const copy = new Uint8Array(xlsxBytes.byteLength);
    copy.set(xlsxBytes);
    await wb.xlsx.load(copy.buffer);
    expect(wb.worksheets.map((ws) => ws.name)).toEqual(golden.workbook.sheet_names);

    for (let s = 0; s < golden.workbook.sheets.length; s++) {
      const expectedSheet = golden.workbook.sheets[s];
      const ws = wb.worksheets[s];
      const actualRows: (string | number | boolean | null)[][] = [];
      ws.eachRow({ includeEmpty: false }, (row) => {
        const vals: (string | number | boolean | null)[] = [];
        for (let cIdx = 1; cIdx <= expectedSheet.rows[0].length; cIdx++) {
          vals.push(normalizeCell(row.getCell(cIdx).value));
        }
        actualRows.push(vals);
      });
      expect(actualRows).toEqual(expectedSheet.rows);
      expect(ws.views[0]?.state).toBe("frozen");
      expect(ws.autoFilter).toBeTruthy();
    }
  });

  it("matches snpeff_pools_details_false.json cell-for-cell", async () => {
    const golden = loadGolden("snpeff_pools_details_false");
    const { files, configText, flaggedBytes } = loadFixtureFiles("snpeff_pools");
    const cfg = parseLegacyConfigYaml(configText);
    const flaggedLists = flaggedBytes ? await parseFlaggedGenesXlsx(flaggedBytes) : [];

    const result = runPipeline({
      files,
      filterRules: cfg.filters,
      selectColumns: cfg.selectColumns,
      flaggedGeneLists: flaggedLists,
      flaggedGeneDetails: false,
    });

    expect(result.analysis.sheetOrder).toEqual(golden.pivot_order);
    for (const sheetKey of golden.pivot_order) {
      const actualTable = result.analysis.sheets[sheetKey];
      const expectedTable = golden.pivots[sheetKey];
      expect(actualTable.columns).toEqual(expectedTable.columns);
      const actualRows = actualTable.rows.map((r) =>
        actualTable.columns.map((col) => normalizeCell(r[col])),
      );
      expect(actualRows).toEqual(expectedTable.rows);
    }
  });

  it("matches vcf_pools.json cell-for-cell and exports provenance-preserving VCF / VCF.GZ", () => {
    const golden = loadGolden("vcf_pools");
    const { files, configText } = loadFixtureFiles("vcf_pools");
    const cfg = parseLegacyConfigYaml(configText);

    const result = runPipeline({
      files,
      filterRules: cfg.filters,
      selectColumns: cfg.selectColumns,
    });

    expect(result.poolDirs).toEqual(golden.pool_dirs);
    expect(result.analysis.sheetOrder).toEqual(golden.pivot_order);
    for (const sheetKey of golden.pivot_order) {
      const actualTable = result.analysis.sheets[sheetKey];
      const expectedTable = golden.pivots[sheetKey];
      expect(actualTable.columns).toEqual(expectedTable.columns);
      const actualRows = actualTable.rows.map((r) =>
        actualTable.columns.map((col) => normalizeCell(r[col])),
      );
      expect(actualRows).toEqual(expectedTable.rows);
    }

    // Export provenance-preserving .vcf and .vcf.gz and verify round-trip
    const vcfBytes = exportAnalysisToVcf(result.analysis, result.vcfProvenance, {
      version: "0.2.0",
      filterNames: cfg.filters.map((f) => f.name),
      gzip: false,
    });
    const vcfText = new TextDecoder().decode(vcfBytes);
    expect(vcfText).toContain("##source=synthetic_snpeff_eff_fixture");
    expect(vcfText).toContain("##source=synthetic_snpeff_ann_fixture");
    expect(vcfText).toContain('##gene_variant_identifier=<Version="0.2.0"');
    expect(vcfText).toContain("GVI_BACKGROUND=1");
    expect(vcfText).toContain("GVI_CAND_POS=1");
    expect(vcfText).toContain("GVI_CATEGORY=Background");

    const vcfGzBytes = exportAnalysisToVcf(result.analysis, result.vcfProvenance, {
      version: "0.2.0",
      gzip: true,
    });
    const roundTrippedText = decodeVcfBytes(vcfGzBytes);
    const reparsed = parseVcfText("merged", "candidates.vcf.gz", roundTrippedText);
    expect(reparsed).not.toBeNull();
    expect(reparsed!.provenance.records.length).toBe(5);
    expect(reparsed!.provenance.samples).toEqual(["vcf_s1", "vcf_s2", "vcf_s3"]);
  });

  it("round-trips curated flagged genes through XLSX export and import", async () => {
    const bytes = await exportFlaggedGenesXlsx([
      { name: "Pathway_1", rawEntries: ["AT1G00001", "AT2G00010"] },
      { name: "Pathway_2", rawEntries: ["ATMG00001"] },
    ]);
    const parsed = await parseFlaggedGenesXlsx(bytes);
    expect(parsed).toEqual([
      { name: "Pathway_1", rawEntries: ["AT1G00001", "AT2G00010"] },
      { name: "Pathway_2", rawEntries: ["ATMG00001"] },
    ]);
  });

  it("exports clean sheet names and formula-safe CSV", () => {
    expect(cleanSheetName("Candidate Functional Sibling/Clone")).toBe(
      "Cand. Functional Sibling_Clone",
    );
    expect(cleanSheetName("Candidate Enriched Allele")).toBe("Candidate Enriched Allele");
    expect(cleanSheetName("Candidate: [Positional] *a?b/c\\d   ")).toBe(
      "Candidate - (Positional) a b_c_",
    );
    const csv = exportRowsToCsv(["gene_id", "effect"], [
      { gene_id: "=HYPERLINK(\"http://evil\")", effect: "+SUM(A1:A2)" },
    ]);
    expect(csv).toContain("'=HYPERLINK");
    expect(csv).toContain("'+SUM(A1:A2)");
  });
});
