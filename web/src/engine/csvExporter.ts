/**
 * Formula-injection-safe RFC 4180 CSV exporter for Output Navigator views.
 */

import { outputColumnTitle, type VariantRow } from "./columns.ts";
import { neutralizeFormulaCell } from "./limits.ts";

function escapeCsvCell(raw: unknown): string {
  if (raw === null || raw === undefined) return "";
  const str = typeof raw === "string" ? neutralizeFormulaCell(raw) : String(raw);
  if (/[",\r\n]/.test(str)) {
    return `"${str.replace(/"/g, '""')}"`;
  }
  return str;
}

export function exportRowsToCsv(
  columns: readonly string[],
  rows: readonly VariantRow[],
): string {
  const header = columns.map((col) => escapeCsvCell(outputColumnTitle(col))).join(",");
  const body = rows.map((row) => columns.map((col) => escapeCsvCell(row[col])).join(","));
  return `${[header, ...body].join("\n")}\n`;
}
