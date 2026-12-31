/**
 * Exact-parity SnpEff TXT parser mirroring `src/gvi/importers/snp_eff_importer/__init__.py`.
 */

import {
  COL,
  COLUMNS,
  FLOAT64_DEFAULT,
  INT64_DEFAULT,
  normalizeColumns,
  type CellValue,
  type VariantRow,
} from "./columns.ts";
import type { BooleanFilterTree, RuleAudit } from "./filterTree.ts";
import { DEFAULT_LIMITS, GuardrailError, type EngineLimits } from "./limits.ts";

const COMMENT_START = "# ";
const HEADER_START = `${COMMENT_START}${COLUMNS[COL.chromo].title}`;

export function isSnpEffText(text: string): boolean {
  const lines = text.split(/\r?\n/);
  for (const line of lines) {
    if (line.startsWith(HEADER_START)) {
      const rawCols = line.slice(COMMENT_START.length).trim().split("\t");
      return normalizeColumns(rawCols).some((col) => col !== null);
    }
  }
  return false;
}

export function extractSampleName(filename: string): string {
  const base = filename.split(/[\\/]/).pop() ?? filename;
  const dotIdx = base.lastIndexOf(".");
  return dotIdx > 0 ? base.slice(0, dotIdx) : base;
}

export interface ParseResult {
  readonly rows: VariantRow[];
  readonly columns: string[];
  readonly audits: readonly RuleAudit[];
  readonly inputRows: number;
}

export function parseSnpEffText(
  poolDir: string,
  filename: string,
  text: string,
  options: {
    filter?: BooleanFilterTree;
    select?: readonly string[];
    limits?: EngineLimits;
  } = {},
): ParseResult | null {
  const limits = options.limits ?? DEFAULT_LIMITS;
  const lines = text.split(/\r?\n/);
  let headerRaw: string | null = null;
  for (const line of lines) {
    if (line.startsWith(HEADER_START)) {
      headerRaw = line;
      break;
    }
  }
  if (!headerRaw) return null;

  const rawCols = headerRaw.slice(COMMENT_START.length).trim().split("\t");
  const normalized = normalizeColumns(rawCols);
  const useIndices: Array<{ index: number; key: string }> = [];
  for (let i = 0; i < normalized.length; i++) {
    const key = normalized[i];
    if (key !== null) {
      useIndices.push({ index: i, key });
    }
  }
  if (useIndices.length === 0) return null;

  const sampleName = extractSampleName(filename);
  const rawRows: VariantRow[] = [];

  for (const line of lines) {
    if (!line || line.startsWith("#")) continue;
    if (rawRows.length >= limits.maxTotalRows) {
      throw new GuardrailError(
        `Row count exceeded limit (${limits.maxTotalRows} rows) while parsing ${filename}.`,
      );
    }
    const fields = line.split("\t");
    const row: VariantRow = {};
    for (const { index, key } of useIndices) {
      const rawVal = fields[index] ?? "";
      const meta = COLUMNS[key];
      let typed: CellValue = rawVal;
      if (meta.dtype === "int64") {
        const trimmed = rawVal.trim();
        typed = trimmed === "" ? INT64_DEFAULT : Number.parseInt(trimmed, 10);
        if (Number.isNaN(typed as number)) typed = INT64_DEFAULT;
      } else if (meta.dtype === "float64") {
        const trimmed = rawVal.trim();
        typed = trimmed === "" ? FLOAT64_DEFAULT : Number.parseFloat(trimmed);
        if (Number.isNaN(typed as number)) typed = FLOAT64_DEFAULT;
      }
      row[key] = typed;
    }
    row[COL.pool] = poolDir;
    row[COL.sample] = sampleName;
    rawRows.push(row);
  }

  const inputRows = rawRows.length;
  let filteredRows = rawRows;
  let audits: readonly RuleAudit[] = [];
  if (options.filter) {
    const res = options.filter.applyWithAudit(rawRows);
    filteredRows = res.rows;
    audits = res.audits;
  }

  const selectCols = options.select && options.select.length > 0 ? options.select : null;
  const finalCols = selectCols
    ? [...selectCols, COL.pool, COL.sample]
    : [...useIndices.map((u) => u.key), COL.pool, COL.sample];

  const projectedRows = selectCols
    ? filteredRows.map((row) => {
        const out: VariantRow = {};
        for (const col of finalCols) {
          out[col] = row[col] ?? null;
        }
        return out;
      })
    : filteredRows;

  return {
    rows: projectedRows,
    columns: finalCols,
    audits,
    inputRows,
  };
}
