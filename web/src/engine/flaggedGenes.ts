/**
 * Flagged Genes (Genes of Interest) importer, editor model, and `.xlsx` exporter.
 * Mirrors `src/gvi/importers/flagged_genes_importer/__init__.py`.
 */

import ExcelJS from "exceljs";
import { COL, DEFAULT_GENE_ID_PATTERN } from "./columns.ts";
import { compileSafeRegex, neutralizeFormulaCell } from "./limits.ts";

export interface FlaggedGeneList {
  readonly name: string;
  readonly rawEntries: readonly string[];
}

export interface FlaggedGenesTable {
  readonly columns: readonly string[]; // ['flagged_gene', ...sheetNames] if details else ['flagged_gene']
  readonly byGene: ReadonlyMap<string, Readonly<Record<string, boolean>>>;
  readonly rejectedByList: Readonly<Record<string, readonly string[]>>;
}

/**
 * Parse a multi-sheet `.xlsx` workbook (column A of every sheet, skipping row 1 header
 * to match pandas `pd.read_excel(..., sheet_name=None, usecols=[0])`).
 */
export async function parseFlaggedGenesXlsx(bytes: Uint8Array): Promise<FlaggedGeneList[]> {
  const wb = new ExcelJS.Workbook();
  // ExcelJS expects an ArrayBuffer / Uint8Array view backed by a clean ArrayBuffer
  const copy = new Uint8Array(bytes.byteLength);
  copy.set(bytes);
  await wb.xlsx.load(copy.buffer);

  const lists: FlaggedGeneList[] = [];
  wb.eachSheet((ws) => {
    const entries: string[] = [];
    ws.eachRow({ includeEmpty: false }, (row, rowNumber) => {
      if (rowNumber === 1) return; // pandas read_excel treats row 1 as column header
      const val = row.getCell(1).text?.trim() ?? "";
      if (val) entries.push(val);
    });
    lists.push({ name: ws.name, rawEntries: entries });
  });
  return lists;
}

/**
 * Parse plain text / CSV / TSV pasted gene IDs into raw entries.
 */
export function parseFlaggedGeneText(text: string): string[] {
  return text
    .split(/[\r\n,;\t]+/)
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
}

/**
 * Build the outer-joined FlaggedGenesTable with exact Python `FlaggedGenesImporter` semantics.
 */
export function buildFlaggedGenesTable(
  lists: readonly FlaggedGeneList[],
  options: {
    details?: boolean;
    geneIdPattern?: string | null;
  } = {},
): FlaggedGenesTable {
  const details = options.details ?? false;
  const patternStr =
    options.geneIdPattern === undefined ? DEFAULT_GENE_ID_PATTERN : options.geneIdPattern;
  const regex = patternStr ? compileSafeRegex(patternStr) : null;

  const sheetNames = lists.map((l) => l.name);
  const perSheetSets = new Map<string, Set<string>>();
  const rejectedByList: Record<string, string[]> = {};
  const allGenes = new Set<string>();

  for (const list of lists) {
    const matched = new Set<string>();
    const rejected: string[] = [];
    for (const raw of list.rawEntries) {
      const normalized = raw.toUpperCase().trim();
      if (!normalized || normalized === "NAN") continue;
      if (regex === null || regex.test(normalized)) {
        matched.add(normalized);
        allGenes.add(normalized);
      } else {
        rejected.push(raw);
      }
    }
    perSheetSets.set(list.name, matched);
    rejectedByList[list.name] = rejected;
  }

  const columns = details ? [COL.flagged_gene, ...sheetNames] : [COL.flagged_gene];
  const byGene = new Map<string, Record<string, boolean>>();
  const sortedGenes = Array.from(allGenes).sort();

  for (const gene of sortedGenes) {
    const flags: Record<string, boolean> = { [COL.flagged_gene]: true };
    if (details) {
      for (const sheet of sheetNames) {
        flags[sheet] = perSheetSets.get(sheet)?.has(gene) ?? false;
      }
    }
    byGene.set(gene, flags);
  }

  return { columns, byGene, rejectedByList };
}

/**
 * Export curated gene lists back to a standard multi-sheet `flagged_genes.xlsx` workbook
 * compatible with both Python `gvi --flagged-genes` and future web sessions.
 */
export async function exportFlaggedGenesXlsx(lists: readonly FlaggedGeneList[]): Promise<Uint8Array> {
  const wb = new ExcelJS.Workbook();
  for (const list of lists) {
    const ws = wb.addWorksheet(list.name.slice(0, 31) || "Genes");
    ws.addRow(["Gene_ID"]);
    for (const entry of list.rawEntries) {
      ws.addRow([neutralizeFormulaCell(entry)]);
    }
  }
  const buf = await wb.xlsx.writeBuffer();
  return new Uint8Array(buf);
}
