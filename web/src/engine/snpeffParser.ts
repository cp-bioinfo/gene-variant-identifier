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
import {
  DEFAULT_LIMITS,
  forEachLine,
  GuardrailError,
  parseStrictFloat,
  parseStrictInt,
  type EngineLimits,
} from "./limits.ts";

const COMMENT_START = "# ";
const HEADER_START = `${COMMENT_START}${COLUMNS[COL.chromo].title}`;

export function isSnpEffText(text: string): boolean {
  let found = false;
  forEachLine(text, (line) => {
    if (line.startsWith(HEADER_START)) {
      const rawCols = line.slice(COMMENT_START.length).trim().split("\t");
      found = normalizeColumns(rawCols).some((col) => col !== null);
      return false;
    }
  });
  return found;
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
  let headerRaw: string | null = null;
  forEachLine(text, (line) => {
    if (line.startsWith(HEADER_START)) {
      headerRaw = line;
      return false;
    }
  });
  if (!headerRaw) return null;

  const rawCols = (headerRaw as string).slice(COMMENT_START.length).trim().split("\t");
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

  forEachLine(text, (line) => {
    if (!line || line.startsWith("#")) return;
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
        typed = parseStrictInt(rawVal, INT64_DEFAULT);
      } else if (meta.dtype === "float64") {
        typed = parseStrictFloat(rawVal, FLOAT64_DEFAULT);
      }
      row[key] = typed;
    }
    row[COL.pool] = poolDir;
    row[COL.sample] = sampleName;
    rawRows.push(row);
  });

  // Compute Multiple Isoform Impacts (Y/N) across raw rows in this file before filtering
  const presentCols = new Set(useIndices.map((u) => u.key));
  const keyCols = [COL.chromo, COL.pos, COL.ref, COL.change].filter((k) => presentCols.has(k));
  if (keyCols.length > 0 && (presentCols.has(COL.effect) || presentCols.has(COL.effect_impact))) {
    const sigsByAllele = new Map<string, Set<string>>();
    const rowKeys: string[] = new Array(rawRows.length);
    for (let i = 0; i < rawRows.length; i++) {
      const r = rawRows[i];
      const alleleKey = keyCols.map((k) => String(r[k] ?? "")).join("\0");
      rowKeys[i] = alleleKey;
      const impS = presentCols.has(COL.effect_impact)
        ? String(r[COL.effect_impact] ?? "").trim().toUpperCase()
        : "";
      const effS = presentCols.has(COL.effect)
        ? String(r[COL.effect] ?? "").trim().toUpperCase()
        : "";
      if (impS || effS) {
        let set = sigsByAllele.get(alleleKey);
        if (!set) {
          set = new Set();
          sigsByAllele.set(alleleKey, set);
        }
        set.add(`${impS}\u001f${effS}`);
      }
    }
    for (let i = 0; i < rawRows.length; i++) {
      const count = sigsByAllele.get(rowKeys[i])?.size ?? 0;
      rawRows[i][COL.multi_isoform_impacts] = count > 1 ? "Y" : "N";
    }
  } else {
    for (const r of rawRows) {
      r[COL.multi_isoform_impacts] = "N";
    }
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
  const extraMulti =
    selectCols && !selectCols.includes(COL.multi_isoform_impacts)
      ? [COL.multi_isoform_impacts]
      : [];
  const finalCols = selectCols
    ? [...selectCols, ...extraMulti, COL.pool, COL.sample]
    : [...useIndices.map((u) => u.key), COL.multi_isoform_impacts, COL.pool, COL.sample];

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
