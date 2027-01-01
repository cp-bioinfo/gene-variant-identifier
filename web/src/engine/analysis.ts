/**
 * Exact-parity multi-pool variant analysis engine mirroring `src/gvi/analysis.py`.
 *
 * Confirmed domain invariants:
 * - `background`: distinct pools - 1 sharing canonical `(chromo, pos, ref, alt)` (IUPAC het-aware)
 * - `cand_pos`: distinct samples - 1 sharing canonical `(pool, chromo, pos, ref, alt)` WITHIN each pool
 * - `cand_gene`: distinct samples - 1 sharing `gene_id` ACROSS non-background rows (0 on background rows)
 * - `cand_gene_hom_ratio`: fraction of non-background rows per `gene_id` matching `homValue` (omitted if absent)
 * - Pool sheet order: natural sort (`natsortCompare`)
 * - Row sort: `chromo` lexical ascending, `pos` numeric ascending, `hh` lexical descending (`Hom` > `Het`)
 */

import {
  COL,
  COLUMNS,
  DEFAULT_HOM_VALUE,
  lexicalCompare,
  natsortCompare,
  type CellValue,
  type VariantRow,
} from "./columns.ts";
import type { FlaggedGenesTable } from "./flaggedGenes.ts";

const IUPAC_AMBIGUITY: Readonly<Record<string, readonly string[]>> = {
  R: ["A", "G"],
  Y: ["C", "T"],
  S: ["C", "G"],
  W: ["A", "T"],
  K: ["G", "T"],
  M: ["A", "C"],
  B: ["C", "G", "T"],
  D: ["A", "G", "T"],
  H: ["A", "C", "T"],
  V: ["A", "C", "G"],
  N: ["A", "C", "G", "T"],
};

export function canonicalAltAllele(ref: CellValue | undefined, change: CellValue | undefined): string {
  const refS = ref === null || ref === undefined ? "" : String(ref).trim().toUpperCase();
  const chgS = change === null || change === undefined ? "" : String(change).trim().toUpperCase();
  if (refS.length === 1 && chgS.length === 1 && Object.hasOwn(IUPAC_AMBIGUITY, chgS)) {
    const implied = IUPAC_AMBIGUITY[chgS].filter((base) => base !== refS);
    if (implied.length === 1) return implied[0];
    if (implied.length > 1) return implied.join("/");
  }
  return chgS;
}

export interface DataTable {
  readonly columns: readonly string[];
  readonly rows: readonly VariantRow[];
}

export interface AnalysisOutput {
  readonly sheetOrder: readonly string[];
  readonly sheets: Readonly<Record<string, DataTable>>;
  readonly enriched: DataTable;
}

function compareScalar(a: CellValue, b: CellValue, ascending: boolean): number {
  const dir = ascending ? 1 : -1;
  if (a === b) return 0;
  if (a === null || a === undefined) return 1;
  if (b === null || b === undefined) return -1;
  if (typeof a === "number" && typeof b === "number") {
    return (a - b) * dir;
  }
  if (typeof a === "boolean" && typeof b === "boolean") {
    return ((a ? 1 : 0) - (b ? 1 : 0)) * dir;
  }
  return lexicalCompare(String(a), String(b)) * dir;
}

function sortRows(
  rows: readonly VariantRow[],
  keys: readonly { col: string; ascending: boolean }[],
): VariantRow[] {
  return [...rows].sort((a, b) => {
    for (const { col, ascending } of keys) {
      const cmp = compareScalar(a[col] ?? null, b[col] ?? null, ascending);
      if (cmp !== 0) return cmp;
    }
    return 0;
  });
}

function roundRatio(value: number): number {
  return Math.round(value * 1e10) / 1e10;
}

export function analyseVariants(
  inputRows: readonly VariantRow[],
  inputColumns: readonly string[],
  options: {
    flaggedGenes?: FlaggedGenesTable | null;
    includeFlaggedSummary?: boolean;
    homValue?: string;
  } = {},
): AnalysisOutput {
  const homValue = options.homValue ?? DEFAULT_HOM_VALUE;
  const flagged = options.flaggedGenes ?? null;

  const baseCols = [...inputColumns];
  const enrichedRows: VariantRow[] = inputRows.map((row) => ({ ...row }));

  // 1. Merge flagged genes
  if (flagged && flagged.byGene.size > 0) {
    for (const col of flagged.columns) {
      if (!baseCols.includes(col)) baseCols.push(col);
    }
    for (const row of enrichedRows) {
      const geneKey = String(row[COL.gene_id] ?? "");
      const flags = flagged.byGene.get(geneKey);
      for (const col of flagged.columns) {
        row[col] = flags ? Boolean(flags[col]) : false;
      }
    }
  }

  // 2. Background & Candidate Positional mutations keyed by canonical (ref, alt)
  const hasAlleleCols = baseCols.includes(COL.ref) && baseCols.includes(COL.change);
  const poolsByPos = new Map<string, Set<string>>();
  const samplesByPoolPos = new Map<string, Set<string>>();

  for (const row of enrichedRows) {
    const chromo = String(row[COL.chromo] ?? "");
    const pos = String(row[COL.pos] ?? "");
    const pool = String(row[COL.pool] ?? "");
    const sample = String(row[COL.sample] ?? "");

    const alleleSuffix = hasAlleleCols
      ? `\0${String(row[COL.ref] ?? "").trim().toUpperCase()}\0${canonicalAltAllele(row[COL.ref], row[COL.change])}`
      : "";

    const bgKey = `${chromo}\0${pos}${alleleSuffix}`;
    let poolSet = poolsByPos.get(bgKey);
    if (!poolSet) {
      poolSet = new Set();
      poolsByPos.set(bgKey, poolSet);
    }
    poolSet.add(pool);

    const cpKey = `${pool}\0${chromo}\0${pos}${alleleSuffix}`;
    let posSampleSet = samplesByPoolPos.get(cpKey);
    if (!posSampleSet) {
      posSampleSet = new Set();
      samplesByPoolPos.set(cpKey, posSampleSet);
    }
    posSampleSet.add(sample);
  }

  for (const row of enrichedRows) {
    const chromo = String(row[COL.chromo] ?? "");
    const pos = String(row[COL.pos] ?? "");
    const pool = String(row[COL.pool] ?? "");
    const alleleSuffix = hasAlleleCols
      ? `\0${String(row[COL.ref] ?? "").trim().toUpperCase()}\0${canonicalAltAllele(row[COL.ref], row[COL.change])}`
      : "";

    row[COL.background] = (poolsByPos.get(`${chromo}\0${pos}${alleleSuffix}`)?.size ?? 1) - 1;
    row[COL.cand_pos] = (samplesByPoolPos.get(`${pool}\0${chromo}\0${pos}${alleleSuffix}`)?.size ?? 1) - 1;
  }

  // 3. Candidate gene mutations & homozygosity ratio strictly over non-background rows
  const samplesByGene = new Map<string, Set<string>>();
  const hhCountsByGene = new Map<string, { hom: number; total: number }>();
  const observedHh = new Set<string>();

  for (const row of enrichedRows) {
    if (Number(row[COL.background] ?? 0) > 0) continue;
    const sample = String(row[COL.sample] ?? "");
    const geneId = String(row[COL.gene_id] ?? "");
    const hhVal = row[COL.hh] !== null && row[COL.hh] !== undefined ? String(row[COL.hh]) : null;

    let geneSampleSet = samplesByGene.get(geneId);
    if (!geneSampleSet) {
      geneSampleSet = new Set();
      samplesByGene.set(geneId, geneSampleSet);
    }
    geneSampleSet.add(sample);

    if (hhVal !== null) observedHh.add(hhVal);
    let hhStat = hhCountsByGene.get(geneId);
    if (!hhStat) {
      hhStat = { hom: 0, total: 0 };
      hhCountsByGene.set(geneId, hhStat);
    }
    hhStat.total += 1;
    if (hhVal === homValue) hhStat.hom += 1;
  }

  const hasHomValue = enrichedRows.length > 0 && observedHh.has(homValue);
  for (const col of [COL.background, COL.cand_pos, COL.cand_gene]) {
    if (!baseCols.includes(col)) baseCols.push(col);
  }
  if (hasHomValue && !baseCols.includes(COL.cand_gene_hom_ratio)) {
    baseCols.push(COL.cand_gene_hom_ratio);
  }

  for (const row of enrichedRows) {
    const geneId = String(row[COL.gene_id] ?? "");
    const isBg = Number(row[COL.background] ?? 0) > 0;
    row[COL.cand_gene] = isBg ? 0 : Math.max(0, (samplesByGene.get(geneId)?.size ?? 1) - 1);

    if (hasHomValue) {
      const stat = hhCountsByGene.get(geneId);
      row[COL.cand_gene_hom_ratio] =
        stat && stat.total > 0 ? roundRatio(stat.hom / stat.total) : null;
    }
  }

  // 6. Per-pool pivot tables (natsorted pool order)
  const rowsByPool = new Map<string, VariantRow[]>();
  for (const row of enrichedRows) {
    const pool = String(row[COL.pool] ?? "");
    let list = rowsByPool.get(pool);
    if (!list) {
      list = [];
      rowsByPool.set(pool, list);
    }
    list.push(row);
  }

  const idxCols = baseCols.filter((col) => col !== COL.sample && col !== COL.pool);
  const sortedPools = Array.from(rowsByPool.keys()).sort(natsortCompare);
  const summaryTitles = new Set<string>([
    COLUMNS[COL.background].title,
    COLUMNS[COL.cand_pos].title,
    COLUMNS[COL.cand_gene].title,
    COLUMNS[COL.flagged_gene].title,
  ]);
  const sheets: Record<string, DataTable> = Object.create(null);
  const sheetOrder: string[] = [];

  for (const pool of sortedPools) {
    const poolRows = rowsByPool.get(pool) ?? [];
    const poolSamples = Array.from(
      new Set(poolRows.map((r) => String(r[COL.sample] ?? ""))),
    ).sort(lexicalCompare);

    const grouped = new Map<string, { base: VariantRow; counts: Map<string, number> }>();
    for (const row of poolRows) {
      const key = idxCols.map((col) => `${typeof row[col]}:${String(row[col])}`).join("\u001f");
      let entry = grouped.get(key);
      if (!entry) {
        const base: VariantRow = Object.create(null);
        for (const col of idxCols) base[col] = row[col] ?? null;
        const counts = new Map<string, number>();
        for (const s of poolSamples) counts.set(s, 0);
        entry = { base, counts };
        grouped.set(key, entry);
      }
      const sampleName = String(row[COL.sample] ?? "");
      entry.counts.set(sampleName, (entry.counts.get(sampleName) ?? 0) + 1);
    }

    const pivotedRows = Array.from(grouped.values()).map(({ base, counts }) => {
      const out: VariantRow = Object.create(null);
      for (const col of idxCols) out[col] = base[col];
      for (const [s, count] of counts.entries()) out[s] = count;
      return out;
    });

    const pivotTieBreakers = [COL.ref, COL.change, COL.gene_id, COL.effect]
      .filter((col) => idxCols.includes(col))
      .map((col) => ({ col, ascending: true }));
    const sortedPivoted = sortRows(pivotedRows, [
      { col: COL.chromo, ascending: true },
      { col: COL.pos, ascending: true },
      { col: COL.hh, ascending: false },
      ...pivotTieBreakers,
    ]);

    const poolSheetKey = summaryTitles.has(pool) ? `Pool: ${pool}` : pool;
    sheets[poolSheetKey] = {
      columns: [...idxCols, ...poolSamples],
      rows: sortedPivoted,
    };
    sheetOrder.push(poolSheetKey);
  }

  // 7. Summary sheets (deterministic cross-OS / cross-engine tie-break keys)
  const summaryTieBreakers = [COL.pool, COL.sample, COL.ref, COL.change, COL.gene_id, COL.effect]
    .filter((col) => baseCols.includes(col))
    .map((col) => ({ col, ascending: true }));

  const bgTitle = COLUMNS[COL.background].title;
  sheets[bgTitle] = {
    columns: baseCols,
    rows: sortRows(
      enrichedRows.filter((r) => Number(r[COL.background] ?? 0) > 0),
      [
        { col: COL.background, ascending: false },
        { col: COL.chromo, ascending: true },
        { col: COL.pos, ascending: true },
        { col: COL.hh, ascending: false },
        ...summaryTieBreakers,
      ],
    ),
  };
  sheetOrder.push(bgTitle);

  const cpTitle = COLUMNS[COL.cand_pos].title;
  sheets[cpTitle] = {
    columns: baseCols,
    rows: sortRows(
      enrichedRows.filter(
        (r) => Number(r[COL.cand_pos] ?? 0) > 0 && Number(r[COL.background] ?? 0) === 0,
      ),
      [
        { col: COL.cand_pos, ascending: false },
        { col: COL.chromo, ascending: true },
        { col: COL.pos, ascending: true },
        { col: COL.hh, ascending: false },
        ...summaryTieBreakers,
      ],
    ),
  };
  sheetOrder.push(cpTitle);

  const cgTitle = COLUMNS[COL.cand_gene].title;
  sheets[cgTitle] = {
    columns: baseCols,
    rows: sortRows(
      enrichedRows.filter(
        (r) => Number(r[COL.cand_gene] ?? 0) > 0 && Number(r[COL.background] ?? 0) === 0,
      ),
      [
        { col: COL.cand_gene, ascending: false },
        { col: COL.chromo, ascending: true },
        { col: COL.pos, ascending: true },
        { col: COL.hh, ascending: false },
        ...summaryTieBreakers,
      ],
    ),
  };
  sheetOrder.push(cgTitle);

  if (options.includeFlaggedSummary && baseCols.includes(COL.flagged_gene)) {
    const flTitle = COLUMNS[COL.flagged_gene].title;
    sheets[flTitle] = {
      columns: baseCols,
      rows: sortRows(
        enrichedRows.filter(
          (r) => Boolean(r[COL.flagged_gene]) && Number(r[COL.background] ?? 0) === 0,
        ),
        [
          { col: COL.chromo, ascending: true },
          { col: COL.pos, ascending: true },
          { col: COL.hh, ascending: false },
          ...summaryTieBreakers,
        ],
      ),
    };
    sheetOrder.push(flTitle);
  }

  return {
    sheetOrder,
    sheets,
    enriched: { columns: baseCols, rows: enrichedRows },
  };
}
