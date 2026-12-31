/**
 * Client-side formatted `.xlsx` exporter using ExcelJS (`writeBuffer`).
 * Mirrors `src/gvi/exporters/xlsx_exporter/__init__.py` including:
 * - sanitized/deduped <=31-char sheet names
 * - frozen top row (A2) and full autofilter range
 * - 0% format on Gene Hit Homozygosity
 * - gray / yellow / green conditional row highlighting
 * - formula-injection neutralization on untrusted string cells
 */

import type { AnalysisOutput } from "./analysis.ts";
import { COL, COLUMNS, outputColumnTitle } from "./columns.ts";
import { neutralizeFormulaCell } from "./limits.ts";

const EXCEL_MAX_SHEET_NAME = 31;
const DEFAULT_COL_WIDTH = 15;

const SHEET_SUBS: ReadonlyArray<readonly [string, string]> = [
  ["[", "("],
  ["]", ")"],
  [":", " - "],
  ["*", " "],
  ["?", " "],
  ["/", "_"],
  ["\\", "_"],
];

const HIGHLIGHT_RULES: ReadonlyArray<{ readonly col: string; readonly argb: string }> = [
  { col: COL.background, argb: "FF808080" },
  { col: COL.cand_pos, argb: "FFFFFA91" },
  { col: COL.cand_gene, argb: "FFA9E894" },
];

export function cleanSheetName(name: string): string {
  let out = name;
  for (const [bad, good] of SHEET_SUBS) {
    out = out.split(bad).join(good);
  }
  return out.replace(/\s+/g, " ").trim().slice(0, EXCEL_MAX_SHEET_NAME).trimEnd();
}

export function uniqueSheetName(name: string, used: Set<string>): string {
  const base = cleanSheetName(name) || "Sheet";
  if (!used.has(base)) return base;
  let counter = 2;
  while (true) {
    const suffix = `_${counter}`;
    const candidate = `${base.slice(0, EXCEL_MAX_SHEET_NAME - suffix.length).trimEnd()}${suffix}`;
    if (!used.has(candidate)) return candidate;
    counter++;
  }
}

export function colIndexToLetter(zeroBasedIdx: number): string {
  let n = zeroBasedIdx + 1;
  let letters = "";
  while (n > 0) {
    const rem = (n - 1) % 26;
    letters = String.fromCharCode(65 + rem) + letters;
    n = Math.floor((n - 1) / 26);
  }
  return letters;
}

export async function exportAnalysisToXlsx(analysis: AnalysisOutput): Promise<Uint8Array> {
  const { default: ExcelJS } = await import("exceljs");
  const wb = new ExcelJS.Workbook();
  wb.creator = "Gene Variant Identifier (Local-First Web App)";
  wb.created = new Date();

  const usedNames = new Set<string>();

  for (const rawName of analysis.sheetOrder) {
    const table = analysis.sheets[rawName];
    if (!table) continue;

    const sheetName = uniqueSheetName(rawName, usedNames);
    usedNames.add(sheetName);

    const ws = wb.addWorksheet(sheetName, {
      views: [{ state: "frozen", ySplit: 1, xSplit: 0, topLeftCell: "A2" }],
    });

    ws.columns = table.columns.map((colKey) => {
      const meta = Object.hasOwn(COLUMNS, colKey) ? COLUMNS[colKey] : undefined;
      return {
        header: neutralizeFormulaCell(outputColumnTitle(colKey)),
        key: colKey,
        width: DEFAULT_COL_WIDTH,
        style: meta?.xlsxNumFormat ? { numFmt: meta.xlsxNumFormat } : undefined,
      };
    });

    // Style header row cleanly
    const headerRow = ws.getRow(1);
    headerRow.font = { bold: true };

    for (const row of table.rows) {
      const values = table.columns.map((colKey) => {
        const val = row[colKey];
        if (typeof val === "string") return neutralizeFormulaCell(val);
        return val ?? "";
      });
      ws.addRow(values);
    }

    const rowCount = table.rows.length;
    const colCount = table.columns.length;

    if (rowCount > 0 && colCount > 0) {
      ws.autoFilter = {
        from: { row: 1, column: 1 },
        to: { row: rowCount + 1, column: colCount },
      };

      const endColLetter = colIndexToLetter(colCount - 1);
      const rangeRef = `A2:${endColLetter}${rowCount + 1}`;

      for (let rIdx = 0; rIdx < HIGHLIGHT_RULES.length; rIdx++) {
        const rule = HIGHLIGHT_RULES[rIdx];
        const colIdx = table.columns.indexOf(rule.col);
        if (colIdx < 0) continue;
        const colLetter = colIndexToLetter(colIdx);
        ws.addConditionalFormatting({
          ref: rangeRef,
          rules: [
            {
              type: "expression",
              priority: rIdx + 1,
              formulae: [`$${colLetter}2>0`],
              style: {
                fill: {
                  type: "pattern",
                  pattern: "solid",
                  bgColor: { argb: rule.argb },
                  fgColor: { argb: rule.argb },
                },
              },
            },
          ],
        });
      }
    }
  }

  const buffer = await wb.xlsx.writeBuffer();
  return new Uint8Array(buffer);
}
