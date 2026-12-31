/**
 * High-level local-first orchestration pipeline tying parsers, filters, flagged genes,
 * and multi-pool analysis together cleanly for both Vitest and the Web Worker.
 */

import yaml from "js-yaml";
import { analyseVariants, type AnalysisOutput } from "./analysis.ts";
import { COL, COLUMN_KEYS, DEFAULT_HOM_VALUE, lexicalCompare, natsortCompare, type VariantRow } from "./columns.ts";
import { BooleanFilterTree, FilterConfigError, type RuleAudit, type RuleSpec } from "./filterTree.ts";
import { buildFlaggedGenesTable, type FlaggedGeneList } from "./flaggedGenes.ts";
import { assertSafeYamlText, DEFAULT_LIMITS, GuardrailError, type EngineLimits } from "./limits.ts";
import { isSnpEffText, parseSnpEffText } from "./snpeffParser.ts";
import { decodeVcfBytes, isVcfText, parseVcfText, type VcfSourceProvenance } from "./vcfParser.ts";

export interface InputPoolFile {
  readonly pool: string;
  readonly filename: string;
  readonly data: Uint8Array;
}

export interface LegacyYamlConfig {
  readonly filters: RuleSpec[];
  readonly selectColumns: string[];
  readonly flaggedGenesPath?: string;
  readonly flaggedGenesDetails?: boolean;
}

export interface PipelineRequest {
  readonly files: readonly InputPoolFile[];
  readonly filterRules?: readonly RuleSpec[];
  readonly filterYamlText?: string;
  readonly selectColumns?: readonly string[];
  readonly flaggedGeneLists?: readonly FlaggedGeneList[];
  readonly flaggedGeneDetails?: boolean;
  readonly geneIdPattern?: string | null;
  readonly homValue?: string;
  readonly limits?: EngineLimits;
}

export interface PipelineRunResult {
  readonly poolDirs: readonly string[];
  readonly loadedColumns: readonly string[];
  readonly loadedRows: readonly VariantRow[];
  readonly analysis: AnalysisOutput;
  readonly vcfProvenance: readonly VcfSourceProvenance[];
  readonly aggregatedAudits: readonly RuleAudit[];
  readonly appliedFilterNames: readonly string[];
  readonly totalInputRows: number;
  readonly skippedFiles: readonly string[];
  readonly elapsedMs: number;
}

function parseYamlBool(val: unknown): boolean | undefined {
  if (typeof val === "boolean") return val;
  if (typeof val === "string") {
    const lower = val.trim().toLowerCase();
    if (lower === "yes" || lower === "y" || lower === "true" || lower === "on") return true;
    if (lower === "no" || lower === "n" || lower === "false" || lower === "off") return false;
  }
  return undefined;
}

export function parseLegacyConfigYaml(text: string): LegacyYamlConfig {
  assertSafeYamlText(text);
  const loaded = yaml.load(text);
  if (!loaded || typeof loaded !== "object") {
    return { filters: [], selectColumns: [] };
  }
  if (Array.isArray(loaded)) {
    const tree = new BooleanFilterTree(loaded);
    return { filters: tree.rules.map((r) => r.spec), selectColumns: [] };
  }
  const obj = loaded as Record<string, unknown>;
  const rawFilters = obj["Filters"];
  if (rawFilters !== undefined && rawFilters !== null && !Array.isArray(rawFilters)) {
    throw new FilterConfigError("Expected list under 'Filters' in config YAML.");
  }
  const tree = Array.isArray(rawFilters) ? new BooleanFilterTree(rawFilters) : new BooleanFilterTree([]);
  const rawSelect = obj["Select Columns"];
  const selectColumns = Array.isArray(rawSelect) ? rawSelect.map(String) : [];
  const flaggedGenesPath =
    typeof obj["Flagged Genes Path"] === "string" ? obj["Flagged Genes Path"] : undefined;
  const flaggedGenesDetails = parseYamlBool(obj["Flagged Genes Details"]);

  return {
    filters: tree.rules.map((r) => r.spec),
    selectColumns,
    flaggedGenesPath,
    flaggedGenesDetails,
  };
}

export function runPipeline(
  request: PipelineRequest,
  onProgress?: (pct: number, stage: string) => void,
): PipelineRunResult {
  const t0 = performance.now();
  const limits = request.limits ?? DEFAULT_LIMITS;

  onProgress?.(5, "Validating filter rules and columns...");

  const selectCols = request.selectColumns ? [...request.selectColumns] : [];
  for (const col of selectCols) {
    if (!COLUMN_KEYS.includes(col)) {
      throw new Error(
        `Selected column '${col}' not a recognized column key. Must be one of: ${COLUMN_KEYS.join(", ")}`,
      );
    }
  }

  const filterTree =
    request.filterYamlText !== undefined
      ? BooleanFilterTree.fromYamlText(request.filterYamlText)
      : new BooleanFilterTree(request.filterRules ?? []);

  const poolDirs = Array.from(new Set(request.files.map((f) => f.pool))).sort(natsortCompare);
  if (poolDirs.length === 0) {
    throw new Error("No pool files provided. Drop or load at least one pool of SnpEff TXT or VCF files.");
  }

  const allRows: VariantRow[] = [];
  const canonicalColumns: string[] = [];
  const canonicalSet = new Set<string>();
  const addColumns = (cols: readonly string[]) => {
    for (const c of cols) {
      if (!canonicalSet.has(c)) {
        canonicalSet.add(c);
        canonicalColumns.push(c);
      }
    }
  };
  const vcfProvenance: VcfSourceProvenance[] = [];
  const skippedFiles: string[] = [];
  let totalInputRows = 0;

  const auditTotals = filterTree.rules.map(() => ({ before: 0, after: 0 }));

  // Deterministic ordering by natsorted pool, then lexical filename
  const orderedFiles = [...request.files].sort((a, b) => {
    const pCmp = natsortCompare(a.pool, b.pool);
    return pCmp !== 0 ? pCmp : lexicalCompare(a.filename, b.filename);
  });

  for (let i = 0; i < orderedFiles.length; i++) {
    const file = orderedFiles[i];
    const pct = 10 + Math.round(((i + 1) / orderedFiles.length) * 45);
    onProgress?.(pct, `Parsing ${file.pool}/${file.filename}...`);

    if (file.data.byteLength > limits.maxCompressedBytes) {
      throw new GuardrailError(
        `File ${file.filename} (${file.data.byteLength} bytes) exceeds size limit (${limits.maxCompressedBytes} bytes).`,
      );
    }

    const decoded = decodeVcfBytes(file.data, limits);
    if (isVcfText(decoded)) {
      const parsed = parseVcfText(file.pool, file.filename, decoded, {
        filter: filterTree,
        select: selectCols,
        geneIdPattern: request.geneIdPattern,
        limits,
      });
      if (!parsed) {
        skippedFiles.push(`${file.pool}/${file.filename}`);
        continue;
      }
      vcfProvenance.push(parsed.provenance);
      totalInputRows += parsed.inputRows;
      addColumns(parsed.columns);
      for (let rIdx = 0; rIdx < parsed.audits.length && rIdx < auditTotals.length; rIdx++) {
        auditTotals[rIdx].before += parsed.audits[rIdx].before;
        auditTotals[rIdx].after += parsed.audits[rIdx].after;
      }
      if (allRows.length + parsed.rows.length > limits.maxTotalRows) {
        throw new GuardrailError(`Total variant rows exceeded limit (${limits.maxTotalRows}).`);
      }
      allRows.push(...parsed.rows);
    } else if (isSnpEffText(decoded)) {
      const parsed = parseSnpEffText(file.pool, file.filename, decoded, {
        filter: filterTree,
        select: selectCols,
        limits,
      });
      if (!parsed) {
        skippedFiles.push(`${file.pool}/${file.filename}`);
        continue;
      }
      totalInputRows += parsed.inputRows;
      addColumns(parsed.columns);
      for (let rIdx = 0; rIdx < parsed.audits.length && rIdx < auditTotals.length; rIdx++) {
        auditTotals[rIdx].before += parsed.audits[rIdx].before;
        auditTotals[rIdx].after += parsed.audits[rIdx].after;
      }
      if (allRows.length + parsed.rows.length > limits.maxTotalRows) {
        throw new GuardrailError(`Total variant rows exceeded limit (${limits.maxTotalRows}).`);
      }
      allRows.push(...parsed.rows);
    } else {
      skippedFiles.push(`${file.pool}/${file.filename}`);
    }
  }

  onProgress?.(65, "Joining flagged genes and classifying mutations...");

  const hasFlaggedLists = Boolean(request.flaggedGeneLists && request.flaggedGeneLists.length > 0);
  const flaggedTable = hasFlaggedLists
    ? buildFlaggedGenesTable(request.flaggedGeneLists!, {
        details: Boolean(request.flaggedGeneDetails),
        geneIdPattern: request.geneIdPattern,
      })
    : null;

  const analysis = analyseVariants(allRows, canonicalColumns, {
    flaggedGenes: flaggedTable,
    includeFlaggedSummary: hasFlaggedLists,
    homValue: request.homValue ?? DEFAULT_HOM_VALUE,
  });

  const aggregatedAudits: RuleAudit[] = filterTree.rules.map((rule, rIdx) => {
    const agg = auditTotals[rIdx] ?? { before: 0, after: 0 };
    return {
      name: rule.name,
      before: agg.before,
      after: agg.after,
      dropped: agg.before - agg.after,
    };
  });

  onProgress?.(100, "Analysis complete.");

  return {
    poolDirs,
    loadedColumns: canonicalColumns,
    loadedRows: allRows,
    analysis,
    vcfProvenance,
    aggregatedAudits,
    appliedFilterNames: filterTree.rules.map((r) => r.name),
    totalInputRows,
    skippedFiles,
    elapsedMs: performance.now() - t0,
  };
}

export { COL };
