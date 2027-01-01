/**
 * Exact-parity VCF and BGZF `.vcf.gz` parser with full header provenance capture,
 * mirroring `src/gvi/importers/vcf_importer/__init__.py`.
 */

import {
  COL,
  COLUMNS,
  DEFAULT_GENE_ID_PATTERN,
  normalizeColumns,
  type CellValue,
  type VariantRow,
} from "./columns.ts";
import type { BooleanFilterTree, RuleAudit } from "./filterTree.ts";
import {
  compileSafeRegex,
  DEFAULT_LIMITS,
  forEachLine,
  GuardrailError,
  isGzipBytes,
  parseStrictFloat,
  parseStrictInt,
  safeGunzip,
  type EngineLimits,
} from "./limits.ts";

const INFO_LIST_RE = /^.*: '(.+)'\s*$/;
const INFO_SEP_RE = /[|(]/;

const IMPACT_RANK: Readonly<Record<string, number>> = {
  HIGH: 0,
  MODERATE: 1,
  LOW: 2,
  MODIFIER: 3,
};

export interface RawVcfRecord {
  readonly chrom: string;
  readonly normChrom: string;
  readonly pos: number;
  readonly id: string;
  readonly ref: string;
  readonly alts: readonly string[];
  readonly qual: string;
  readonly filter: string;
  readonly infoRaw: string;
  readonly infoMap: Readonly<Record<string, string | true>>;
  readonly formatRaw: string;
  readonly sampleValues: Readonly<Record<string, string>>;
}

export interface VcfSourceProvenance {
  readonly pool: string;
  readonly filename: string;
  readonly headerLines: readonly string[];
  readonly contigs: readonly string[];
  readonly infoIds: readonly string[];
  readonly formatIds: readonly string[];
  readonly filterIds: readonly string[];
  readonly samples: readonly string[];
  readonly records: readonly RawVcfRecord[];
}

export interface VcfParseResult {
  readonly rows: VariantRow[];
  readonly columns: string[];
  readonly provenance: VcfSourceProvenance;
  readonly audits: readonly RuleAudit[];
  readonly inputRows: number;
}

export function decodeVcfBytes(
  data: Uint8Array,
  limits: EngineLimits = DEFAULT_LIMITS,
): string {
  const bytes = isGzipBytes(data) ? safeGunzip(data, limits) : data;
  if (bytes.byteLength > limits.maxDecompressedBytes) {
    throw new GuardrailError(
      `VCF payload (${bytes.byteLength} bytes) exceeds limit (${limits.maxDecompressedBytes} bytes).`,
    );
  }
  return new TextDecoder("utf-8").decode(bytes);
}

export function isVcfText(text: string): boolean {
  const head = text.slice(0, 4096);
  return head.includes("##fileformat=VCF") || head.includes("\n#CHROM\tPOS\t") || head.startsWith("#CHROM\tPOS\t");
}

function parseMetaKeyValues(line: string): Record<string, string> {
  const start = line.indexOf("<");
  const end = line.lastIndexOf(">");
  if (start < 0 || end <= start) return Object.create(null);
  const inner = line.slice(start + 1, end);
  const out: Record<string, string> = Object.create(null);

  let i = 0;
  while (i < inner.length) {
    while (i < inner.length && (inner[i] === "," || inner[i] === " ")) i++;
    const eq = inner.indexOf("=", i);
    if (eq < 0) break;
    const key = inner.slice(i, eq).trim();
    i = eq + 1;
    let val = "";
    if (inner[i] === '"') {
      i++;
      while (i < inner.length && inner[i] !== '"') {
        if (inner[i] === "\\" && i + 1 < inner.length) {
          val += inner[i + 1];
          i += 2;
        } else {
          val += inner[i];
          i++;
        }
      }
      if (inner[i] === '"') i++;
    } else {
      const comma = inner.indexOf(",", i);
      if (comma < 0) {
        val = inner.slice(i).trim();
        i = inner.length;
      } else {
        val = inner.slice(i, comma).trim();
        i = comma;
      }
    }
    out[key] = val;
  }
  return out;
}

function parseInfoField(infoRaw: string): Record<string, string | true> {
  const map: Record<string, string | true> = Object.create(null);
  if (!infoRaw || infoRaw === ".") return map;
  for (const token of infoRaw.split(";")) {
    if (!token) continue;
    const eq = token.indexOf("=");
    if (eq < 0) {
      map[token] = true;
    } else {
      map[token.slice(0, eq)] = token.slice(eq + 1);
    }
  }
  return map;
}

export function parseVcfText(
  poolDir: string,
  filename: string,
  text: string,
  options: {
    filter?: BooleanFilterTree;
    select?: readonly string[];
    geneIdPattern?: string | null;
    limits?: EngineLimits;
  } = {},
): VcfParseResult | null {
  const limits = options.limits ?? DEFAULT_LIMITS;

  const headerLines: string[] = [];
  const contigs: string[] = [];
  const infoDefs = new Map<string, Record<string, string>>();
  const formatIds: string[] = [];
  const filterIds: string[] = [];
  let samples: string[] = [];

  let dataStartOffset = text.length;
  forEachLine(text, (line, nextOffset) => {
    if (line.startsWith("##")) {
      headerLines.push(line);
      if (line.startsWith("##contig=<")) {
        const kv = parseMetaKeyValues(line);
        if (kv.ID) contigs.push(kv.ID);
      } else if (line.startsWith("##INFO=<")) {
        const kv = parseMetaKeyValues(line);
        if (kv.ID) infoDefs.set(kv.ID, kv);
      } else if (line.startsWith("##FORMAT=<")) {
        const kv = parseMetaKeyValues(line);
        if (kv.ID) formatIds.push(kv.ID);
      } else if (line.startsWith("##FILTER=<")) {
        const kv = parseMetaKeyValues(line);
        if (kv.ID) filterIds.push(kv.ID);
      }
    } else if (line.startsWith("#CHROM")) {
      const cols = line.split("\t");
      samples = cols.slice(9);
      dataStartOffset = nextOffset;
      return false;
    }
  });

  const infoIds = Array.from(infoDefs.keys());

  // Mirror Python VcfImporter header checks exactly:
  // TYPE/VARTYPE (no break -> VARTYPE wins if both exist), HOM, EFF/ANN (break -> EFF wins).
  let typeInfoKey: string | null = null;
  for (const id of ["TYPE", "VARTYPE"]) {
    if (infoDefs.has(id)) typeInfoKey = id;
  }
  if (!typeInfoKey) return null;

  let homInfoKey: string | null = null;
  if (infoDefs.has("HOM")) homInfoKey = "HOM";
  const hasFormatGt = formatIds.includes("GT");
  if (!homInfoKey && !hasFormatGt) return null;

  let effInfoKey: string | null = null;
  for (const id of ["EFF", "ANN"]) {
    if (infoDefs.has(id)) {
      effInfoKey = id;
      break;
    }
  }
  if (!effInfoKey) return null;

  const desc = infoDefs.get(effInfoKey)?.Description ?? "";
  const descMatch = INFO_LIST_RE.exec(desc);
  if (!descMatch) return null;

  const effFields = descMatch[1]
    .split(INFO_SEP_RE)
    .map((s) => s.replace(/^[ [\])]+|[ [\])]+$/g, ""));
  if (effFields.length === 0) return null;
  const numEffField = effFields.length;

  const normalizedEffFields = normalizeColumns(effFields);
  let impactIdx: number | null = null;
  let effectIdx: number | null = null;
  for (let i = 0; i < effFields.length; i++) {
    if (
      impactIdx === null &&
      (normalizedEffFields[i] === COL.effect_impact ||
        effFields[i].toLowerCase() === "annotation_impact")
    ) {
      impactIdx = i;
    }
    if (
      effectIdx === null &&
      (normalizedEffFields[i] === COL.effect || effFields[i].toLowerCase() === "annotation")
    ) {
      effectIdx = i;
    }
  }

  const parseEffectEntry = (entry: string): (string | null)[] => {
    const parts: (string | null)[] = entry.split(INFO_SEP_RE).map((s) => {
      const cleaned = s.replace(/^[ )]+|[ )]+$/g, "");
      return cleaned === "" ? null : cleaned;
    });
    while (parts.length < numEffField) parts.push(null);
    return parts.slice(0, numEffField);
  };

  const splitEffects = (
    effRaw: string | true | undefined,
    alt: string,
  ): { fields: (string | null)[]; multiIsoform: "Y" | "N" } => {
    if (!effRaw || effRaw === true) {
      return { fields: new Array<null>(numEffField).fill(null), multiIsoform: "N" };
    }
    let candidates = effRaw.split(",");
    if (candidates.length > 1) {
      const prefix = `${alt}|`;
      const altMatches = candidates.filter((entry) => entry.startsWith(prefix));
      if (altMatches.length > 0) candidates = altMatches;
    }
    const parsed = candidates.map(parseEffectEntry);

    const signatures = new Set<string>();
    for (const entry of parsed) {
      const impS = impactIdx !== null ? (entry[impactIdx] ?? "").trim().toUpperCase() : "";
      const effS = effectIdx !== null ? (entry[effectIdx] ?? "").trim().toUpperCase() : "";
      if (impS || effS) signatures.add(`${impS}\u001f${effS}`);
    }
    const multiIsoform: "Y" | "N" = signatures.size > 1 ? "Y" : "N";

    if (impactIdx !== null && parsed.length > 1) {
      const idx = impactIdx;
      let best = parsed[0];
      let bestRank = best[idx] ? (IMPACT_RANK[best[idx]!.toUpperCase()] ?? 4) : 4;
      for (let i = 1; i < parsed.length; i++) {
        const cur = parsed[i];
        const rank = cur[idx] ? (IMPACT_RANK[cur[idx]!.toUpperCase()] ?? 4) : 4;
        if (rank < bestRank) {
          best = cur;
          bestRank = rank;
        }
      }
      return { fields: best, multiIsoform };
    }
    return { fields: parsed[0], multiIsoform };
  };

  const resolveType = (rawTypes: string | true | undefined, idx: number): string => {
    if (rawTypes === undefined || rawTypes === true) return "UNKNOWN";
    const list = rawTypes.split(",");
    if (idx < list.length) return list[idx].toUpperCase();
    return list.length > 0 ? list[list.length - 1].toUpperCase() : "UNKNOWN";
  };

  const rawColumns = [
    COL.chromo,
    COL.pos,
    COL.ref,
    COL.change,
    COL.change_type,
    COL.hh,
    ...effFields,
    COL.multi_isoform_impacts,
    COL.sample,
  ];
  const normalizedColumns = normalizeColumns(rawColumns);
  const resolvedColumns: string[] = [];
  const seenCols = new Set<string>();
  for (let i = 0; i < rawColumns.length; i++) {
    const rawCol = rawColumns[i];
    const normCol = normalizedColumns[i];
    let colName = normCol !== null ? normCol : rawCol;
    if (seenCols.has(colName)) colName = rawCol;
    seenCols.add(colName);
    resolvedColumns.push(colName);
  }

  const rawRecords: RawVcfRecord[] = [];
  const rawRows: VariantRow[] = [];

  forEachLine(
    text,
    (line) => {
      if (!line || line.startsWith("#")) return;
      const fields = line.split("\t");
      if (fields.length < 8) return;

      const chromRaw = fields[0];
      const pos = parseStrictInt(fields[1], -1);
      const id = fields[2] || ".";
      const ref = fields[3];
      const altRaw = fields[4];
      const qual = fields[5] || ".";
      const filter = !fields[6] || fields[6] === "." ? "PASS" : fields[6];
      const infoRaw = fields[7] || ".";
      const formatRaw = fields[8] ?? "";

      if (!altRaw || altRaw === ".") return;
      const alts = altRaw.split(",").filter((a) => a && a !== ".");
      if (alts.length === 0) return;

      const expansion = alts.length * Math.max(samples.length, 1);
      if (expansion > limits.maxRecordExpansion) {
        throw new GuardrailError(
          `VCF record expansion (${expansion} = ${alts.length} alts x ${samples.length} samples) exceeds limit (${limits.maxRecordExpansion}).`,
        );
      }

      const normChrom = chromRaw.startsWith("chr") ? chromRaw : `chr${chromRaw}`;
      const infoMap = parseInfoField(infoRaw);
      const sampleValues: Record<string, string> = Object.create(null);
      for (let s = 0; s < samples.length; s++) {
        sampleValues[samples[s]] = fields[9 + s] ?? ".";
      }

      rawRecords.push({
        chrom: chromRaw,
        normChrom,
        pos,
        id,
        ref,
        alts,
        qual,
        filter,
        infoRaw,
        infoMap,
        formatRaw,
        sampleValues,
      });

      const homVal = homInfoKey !== null ? infoMap[homInfoKey] : undefined;
      const isHom =
        homVal === true ||
        (typeof homVal === "string" && homVal !== "0" && homVal.toLowerCase() !== "false");
      const infoHh = isHom ? "Hom" : "Het";
      const fmtKeys = formatRaw ? formatRaw.split(":") : [];
      const gtIdx = hasFormatGt ? fmtKeys.indexOf("GT") : -1;

      for (let aIdx = 0; aIdx < alts.length; aIdx++) {
        const alt = alts[aIdx];
        const altNum = aIdx + 1;
        const vtype = resolveType(infoMap[typeInfoKey], aIdx);
        const { fields: effects, multiIsoform } = splitEffects(infoMap[effInfoKey], alt);

        for (const sample of samples) {
          let hh = infoHh;
          if (gtIdx >= 0) {
            const rawSample = sampleValues[sample] ?? ".";
            const gtRaw = rawSample.split(":")[gtIdx] ?? ".";
            const alleleTokens = gtRaw.split(/[|/]/).filter((tok) => tok !== "" && tok !== ".");
            if (alleleTokens.length > 0) {
              const called = alleleTokens.map((tok) => Number(tok)).filter((n) => Number.isInteger(n));
              if (called.length > 0) {
                if (!called.includes(altNum)) continue;
                hh = called.every((a) => a === altNum) ? "Hom" : "Het";
              } else if (homInfoKey !== null && samples.length === 1) {
                hh = infoHh;
              } else {
                continue;
              }
            } else if (homInfoKey !== null && samples.length === 1) {
              hh = infoHh;
            } else {
              continue;
            }
          }

          if (rawRows.length >= limits.maxTotalRows) {
            throw new GuardrailError(
              `Row count exceeded limit (${limits.maxTotalRows} rows) while parsing ${filename}.`,
            );
          }
          const values: CellValue[] = [
            normChrom,
            pos,
            ref,
            alt,
            vtype,
            hh,
            ...effects,
            multiIsoform,
            sample,
          ];
          const row: VariantRow = {};
          for (let cIdx = 0; cIdx < resolvedColumns.length; cIdx++) {
            const col = resolvedColumns[cIdx];
            let val: CellValue = values[cIdx] ?? null;
            const meta = COLUMNS[col];
            if (meta) {
              if (meta.dtype === "int64") {
                if (val === null || val === "") {
                  val = meta.naFill;
                } else {
                  val =
                    typeof val === "number"
                      ? Number.isFinite(val)
                        ? val
                        : meta.naFill
                      : parseStrictInt(String(val), meta.naFill as number);
                }
              } else if (meta.dtype === "float64") {
                if (val === null || val === "") {
                  val = meta.naFill;
                } else {
                  val =
                    typeof val === "number"
                      ? Number.isFinite(val)
                        ? val
                        : meta.naFill
                      : parseStrictFloat(String(val), meta.naFill as number);
                }
              } else if (val === null && meta.naFill !== null) {
                val = meta.naFill;
              }
            }
            row[col] = val;
          }
          rawRows.push(row);
        }
      }
    },
    dataStartOffset,
  );

  // Gene ID derivation when Gene_ID absent (mirrors Python VcfImporter lines 199-236)
  const columnsPresent = [...resolvedColumns];
  if (!columnsPresent.includes(COL.gene_id)) {
    const patternStr =
      options.geneIdPattern === undefined ? DEFAULT_GENE_ID_PATTERN : options.geneIdPattern;
    const geneRegex = patternStr ? compileSafeRegex(patternStr, { anchored: true }) : null;

    const candidates: Array<{ key: string; matches: number; values: string[] }> = [];
    if (columnsPresent.includes(COL.gene_name)) {
      const vals = rawRows.map((r) => String(r[COL.gene_name] ?? ""));
      const matches = vals.reduce((acc, v) => {
        const norm = v.trim().toUpperCase();
        return acc + (geneRegex ? (geneRegex.test(norm) ? 1 : 0) : norm !== "" ? 1 : 0);
      }, 0);
      candidates.push({ key: COL.gene_name, matches, values: vals });
    }
    if (columnsPresent.includes(COL.transcript_id)) {
      const vals = rawRows.map((r) => String(r[COL.transcript_id] ?? "").split(".")[0]);
      const matches = vals.reduce((acc, v) => {
        const norm = v.trim().toUpperCase();
        return acc + (geneRegex ? (geneRegex.test(norm) ? 1 : 0) : norm !== "" ? 1 : 0);
      }, 0);
      candidates.push({ key: COL.transcript_id, matches, values: vals });
    }
    if (candidates.length > 0) {
      candidates.sort((a, b) => b.matches - a.matches);
      const best = candidates[0];
      for (let i = 0; i < rawRows.length; i++) {
        rawRows[i][COL.gene_id] = best.values[i];
      }
      columnsPresent.push(COL.gene_id);
    }
  }

  for (const row of rawRows) {
    row[COL.pool] = poolDir;
  }

  const inputRows = rawRows.length;
  let filteredRows = rawRows;
  let audits: readonly RuleAudit[] = [];
  if (rawRows.length > 0 && options.filter) {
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
    : [...columnsPresent, COL.pool];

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
    provenance: {
      pool: poolDir,
      filename,
      headerLines,
      contigs,
      infoIds,
      formatIds,
      filterIds,
      samples,
      records: rawRecords,
    },
    audits,
    inputRows,
  };
}
