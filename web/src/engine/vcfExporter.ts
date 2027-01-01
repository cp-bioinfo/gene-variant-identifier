/**
 * Client-side provenance-preserving VCF and `.vcf.gz` exporter mirroring
 * `src/gvi/exporters/vcf_exporter/__init__.py`.
 */

import type { AnalysisOutput } from "./analysis.ts";
import { bgzfEncode } from "./bgzf.ts";
import { COL, COLUMNS } from "./columns.ts";
import type { RawVcfRecord, VcfSourceProvenance } from "./vcfParser.ts";

const GVI_INFO_HEADERS = [
  '##INFO=<ID=GVI_POOL,Number=.,Type=String,Description="Pool(s) containing this variant">',
  '##INFO=<ID=GVI_BACKGROUND,Number=1,Type=Integer,Description="Distinct pools minus one sharing canonical (chrom, pos, ref, alt)">',
  '##INFO=<ID=GVI_CAND_POS,Number=1,Type=Integer,Description="Candidate Functional Sibling/Clone count: distinct samples minus one sharing canonical (pool, chrom, pos, ref, alt) within pool">',
  '##INFO=<ID=GVI_CAND_GENE,Number=1,Type=Integer,Description="Candidate Enriched Allele count: distinct non-background samples minus one sharing gene_id across all pools">',
  '##INFO=<ID=GVI_GENE_HOM_RATIO,Number=1,Type=Float,Description="Fraction of non-background homozygous hits for this gene">',
  '##INFO=<ID=GVI_FLAGGED,Number=0,Type=Flag,Description="Variant gene appears in flagged-genes workbook">',
  '##INFO=<ID=GVI_MULTI_ISOFORM_IMPACT,Number=1,Type=String,Description="Whether multiple distinct isoform impacts exist for this allele (Y/N)">',
  '##INFO=<ID=GVI_CATEGORY,Number=.,Type=String,Description="GVI summary classification(s): Background, Candidate_Functional_Sibling_Clone, Candidate_Enriched_Allele, Flagged_Gene">',
];

const SUMMARY_TITLES = new Set([
  COLUMNS[COL.background].title,
  COLUMNS[COL.cand_pos].title,
  COLUMNS[COL.cand_gene].title,
  COLUMNS[COL.flagged_gene].title,
]);

interface VariantAnno {
  pools: string[];
  background: number;
  candPos: number;
  candGene: number;
  homRatio: number | null;
  flagged: boolean;
  multiIsoform: boolean;
}

function normChrom(chrom: string): string {
  return chrom.startsWith("chr") ? chrom : `chr${chrom}`;
}

function categoriesFor(a: VariantAnno): string[] {
  const cats: string[] = [];
  if (a.background > 0) cats.push("Background");
  if (a.candPos > 0 && a.background === 0) cats.push("Candidate_Functional_Sibling_Clone");
  if (a.candGene > 0 && a.background === 0) cats.push("Candidate_Enriched_Allele");
  if (a.flagged && a.background === 0) cats.push("Flagged_Gene");
  return cats.length > 0 ? cats : ["Unclassified"];
}

export function exportAnalysisToVcf(
  analysis: AnalysisOutput,
  provenance: readonly VcfSourceProvenance[],
  options: {
    version?: string;
    filterNames?: readonly string[];
    gzip?: boolean;
  } = {},
): Uint8Array {
  if (provenance.length === 0) {
    throw new Error(
      "VCF export requires VCF inputs to preserve source VCF headers, contigs, and genotype fields.",
    );
  }

  // 1. Collect per-variant annotations from pool sheets
  const annotations = new Map<string, VariantAnno>();
  for (const name of analysis.sheetOrder) {
    if (SUMMARY_TITLES.has(name)) continue;
    const table = analysis.sheets[name];
    if (!table) continue;
    for (const row of table.rows) {
      const key = `${normChrom(String(row[COL.chromo] ?? ""))}\0${Number(row[COL.pos])}\0${String(row[COL.ref] ?? "")}\0${String(row[COL.change] ?? "")}`;
      let anno = annotations.get(key);
      if (!anno) {
        anno = {
          pools: [],
          background: 0,
          candPos: 0,
          candGene: 0,
          homRatio: null,
          flagged: false,
          multiIsoform: false,
        };
        annotations.set(key, anno);
      }
      if (!anno.pools.includes(name)) anno.pools.push(name);
      anno.background = Math.max(anno.background, Number(row[COL.background] ?? 0));
      anno.candPos = Math.max(anno.candPos, Number(row[COL.cand_pos] ?? 0));
      anno.candGene = Math.max(anno.candGene, Number(row[COL.cand_gene] ?? 0));
      if (row[COL.cand_gene_hom_ratio] !== undefined && row[COL.cand_gene_hom_ratio] !== null) {
        anno.homRatio = Number(row[COL.cand_gene_hom_ratio]);
      }
      if (Boolean(row[COL.flagged_gene])) anno.flagged = true;
      if (String(row[COL.multi_isoform_impacts] ?? "").trim().toUpperCase() === "Y") {
        anno.multiIsoform = true;
      }
    }
  }

function sanitizeHeaderQuoted(value: string): string {
  return value.replace(/[\r\n]+/g, " ").replace(/"/g, "'");
}

function sanitizeInfoToken(value: string): string {
  return value.replace(/[;=\s\r\n,]+/g, "_");
}

function headerDedupKey(line: string): string {
  const m = /^##(INFO|FORMAT|FILTER|contig)=<.*?\bID=([^,>]+)/.exec(line);
  if (m) return `${m[1]}:${m[2]}`;
  return line;
}

const GVI_INFO_KEYS = new Set([
  "GVI_POOL",
  "GVI_BACKGROUND",
  "GVI_CAND_POS",
  "GVI_CAND_GENE",
  "GVI_GENE_HOM_RATIO",
  "GVI_FLAGGED",
  "GVI_MULTI_ISOFORM_IMPACT",
  "GVI_CATEGORY",
]);

  // 2. Merge upstream header lines (deduplicated by (type, ID)) and sample order
  const mergedHeaderLines: string[] = ["##fileformat=VCFv4.2"];
  const seenKeys = new Set<string>(["##fileformat=VCFv4.2"]);
  const contigOrder: string[] = [];
  const mergedSamples: string[] = [];

  for (const prov of provenance) {
    for (const rawLine of prov.headerLines) {
      if (rawLine.startsWith("##fileformat=")) continue;
      let line = rawLine.replace(/[\r\n]+/g, " ");
      if (line.startsWith("##contig=<")) {
        line = line.replace(/ID=([^,>]+)/, (_m, id: string) => {
          const cid = normChrom(id);
          if (!contigOrder.includes(cid)) contigOrder.push(cid);
          return `ID=${cid}`;
        });
      }
      const dedupKey = headerDedupKey(line);
      if (!seenKeys.has(dedupKey)) {
        seenKeys.add(dedupKey);
        mergedHeaderLines.push(line);
      }
    }
    for (const sample of prov.samples) {
      if (!mergedSamples.includes(sample)) mergedSamples.push(sample);
    }
  }

  for (const gviLine of GVI_INFO_HEADERS) {
    const dedupKey = headerDedupKey(gviLine);
    if (!seenKeys.has(dedupKey)) {
      seenKeys.add(dedupKey);
      mergedHeaderLines.push(gviLine);
    }
  }

  const utcNow = new Date().toISOString().replace(/\.\d{3}Z$/, "Z");
  const version = sanitizeHeaderQuoted(options.version ?? "0.2.0");
  const pools = sanitizeHeaderQuoted(Array.from(new Set(provenance.map((p) => p.pool))).join(","));
  const sources = sanitizeHeaderQuoted(
    provenance.map((p) => p.filename.split(/[\\/]/).pop() ?? p.filename).join(","),
  );
  const filters =
    options.filterNames && options.filterNames.length > 0
      ? sanitizeHeaderQuoted(options.filterNames.join(";"))
      : "none";
  mergedHeaderLines.push(
    `##gene_variant_identifier=<Version="${version}",Date="${utcNow}",Pools="${pools}",Sources="${sources}",Filters="${filters}">`,
  );

  // 3. Merge matching source VCF records across pools with aligned FORMAT fields
  interface MergedRecord {
    base: RawVcfRecord;
    infoParts: Map<string, string | true>;
    formatKeys: string[];
    samples: Map<string, Map<string, string>>;
    annos: VariantAnno[];
  }
  const merged = new Map<string, MergedRecord>();

  for (const prov of provenance) {
    for (const rec of prov.records) {
      const matchedAnnos: VariantAnno[] = [];
      for (const alt of rec.alts) {
        const anno = annotations.get(`${rec.normChrom}\0${rec.pos}\0${rec.ref}\0${alt}`);
        if (anno) matchedAnnos.push(anno);
      }
      if (matchedAnnos.length === 0) continue;

      const recFmtKeys = (rec.formatRaw || "GT").split(":").filter(Boolean);
      const recKey = `${rec.normChrom}\0${rec.pos}\0${rec.ref}\0${rec.alts.join(",")}`;
      let entry = merged.get(recKey);
      if (!entry) {
        entry = {
          base: rec,
          infoParts: new Map(Object.entries(rec.infoMap).filter(([k]) => !GVI_INFO_KEYS.has(k))),
          formatKeys: [...recFmtKeys],
          samples: new Map(),
          annos: [],
        };
        merged.set(recKey, entry);
      } else {
        for (const [k, v] of Object.entries(rec.infoMap)) {
          if (!GVI_INFO_KEYS.has(k) && !entry.infoParts.has(k)) entry.infoParts.set(k, v);
        }
        for (const fk of recFmtKeys) {
          if (!entry.formatKeys.includes(fk)) entry.formatKeys.push(fk);
        }
      }
      entry.annos.push(...matchedAnnos);
      for (const [s, val] of Object.entries(rec.sampleValues)) {
        const subVals = val.split(":");
        const fieldMap = new Map<string, string>();
        for (let idx = 0; idx < recFmtKeys.length; idx++) {
          fieldMap.set(recFmtKeys[idx], subVals[idx] ?? ".");
        }
        entry.samples.set(s, fieldMap);
      }
    }
  }

  // Synthesize missing ##contig headers for contig-less core-facility VCFs so
  // records sort cleanly by contig and remain tabix-indexable.
  const observedMissingContigs = Array.from(
    new Set(Array.from(merged.values(), (e) => e.base.normChrom)),
  )
    .filter((cid) => !contigOrder.includes(cid))
    .sort();
  for (const cid of observedMissingContigs) {
    contigOrder.push(cid);
    const contigLine = `##contig=<ID=${cid}>`;
    const key = headerDedupKey(contigLine);
    if (!seenKeys.has(key)) {
      seenKeys.add(key);
      mergedHeaderLines.push(contigLine);
    }
  }

  const contigIdx = new Map(contigOrder.map((cid, idx) => [cid, idx]));
  const sortedEntries = Array.from(merged.values()).sort((a, b) => {
    const ca = contigIdx.get(a.base.normChrom) ?? contigOrder.length;
    const cb = contigIdx.get(b.base.normChrom) ?? contigOrder.length;
    if (ca !== cb) return ca - cb;
    if (a.base.pos !== b.base.pos) return a.base.pos - b.base.pos;
    if (a.base.ref !== b.base.ref) return a.base.ref < b.base.ref ? -1 : 1;
    return 0;
  });

  const outLines: string[] = [
    ...mergedHeaderLines,
    ["#CHROM", "POS", "ID", "REF", "ALT", "QUAL", "FILTER", "INFO", "FORMAT", ...mergedSamples].join(
      "\t",
    ),
  ];

  for (const entry of sortedEntries) {
    const poolsCombined = Array.from(new Set(entry.annos.flatMap((a) => a.pools)));
    const combined: VariantAnno = {
      pools: poolsCombined,
      background: Math.max(...entry.annos.map((a) => a.background)),
      candPos: Math.max(...entry.annos.map((a) => a.candPos)),
      candGene: Math.max(...entry.annos.map((a) => a.candGene)),
      homRatio: entry.annos.find((a) => a.homRatio !== null)?.homRatio ?? null,
      flagged: entry.annos.some((a) => a.flagged),
      multiIsoform: entry.annos.some((a) => a.multiIsoform),
    };

    const infoEntries: string[] = [];
    for (const [k, v] of entry.infoParts.entries()) {
      infoEntries.push(v === true ? k : `${k}=${v}`);
    }
    if (combined.pools.length > 0) {
      infoEntries.push(`GVI_POOL=${combined.pools.map(sanitizeInfoToken).join(",")}`);
    }
    infoEntries.push(`GVI_BACKGROUND=${combined.background}`);
    infoEntries.push(`GVI_CAND_POS=${combined.candPos}`);
    infoEntries.push(`GVI_CAND_GENE=${combined.candGene}`);
    if (combined.homRatio !== null) {
      infoEntries.push(`GVI_GENE_HOM_RATIO=${Number(combined.homRatio.toFixed(6))}`);
    }
    if (combined.flagged) infoEntries.push("GVI_FLAGGED");
    infoEntries.push(`GVI_MULTI_ISOFORM_IMPACT=${combined.multiIsoform ? "Y" : "N"}`);
    infoEntries.push(`GVI_CATEGORY=${categoriesFor(combined).join(",")}`);

    const fmtKeys = entry.formatKeys.length > 0 ? entry.formatKeys : ["GT"];
    const fmt = fmtKeys.join(":");
    const sampleCols = mergedSamples.map((s) => {
      const fieldMap = entry.samples.get(s);
      if (!fieldMap) {
        return fmtKeys.map((fk) => (fk === "GT" ? "./." : ".")).join(":");
      }
      return fmtKeys.map((fk) => fieldMap.get(fk) ?? (fk === "GT" ? "./." : ".")).join(":");
    });

    outLines.push(
      [
        entry.base.normChrom,
        String(entry.base.pos),
        entry.base.id,
        entry.base.ref,
        entry.base.alts.join(","),
        entry.base.qual,
        entry.base.filter,
        infoEntries.join(";"),
        fmt,
        ...sampleCols,
      ].join("\t"),
    );
  }

  const vcfBytes = new TextEncoder().encode(`${outLines.join("\n")}\n`);
  return options.gzip ? bgzfEncode(vcfBytes) : vcfBytes;
}
