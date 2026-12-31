/**
 * Client-side provenance-preserving VCF and `.vcf.gz` exporter mirroring
 * `src/gvi/exporters/vcf_exporter/__init__.py`.
 */

import { gzipSync } from "fflate";
import type { AnalysisOutput } from "./analysis.ts";
import { COL, COLUMNS } from "./columns.ts";
import type { RawVcfRecord, VcfSourceProvenance } from "./vcfParser.ts";

const GVI_INFO_HEADERS = [
  '##INFO=<ID=GVI_POOL,Number=.,Type=String,Description="Pool(s) containing this variant">',
  '##INFO=<ID=GVI_BACKGROUND,Number=1,Type=Integer,Description="Distinct pools minus one sharing (chrom, pos)">',
  '##INFO=<ID=GVI_CAND_POS,Number=1,Type=Integer,Description="Distinct samples minus one sharing (pool, chrom, pos) within pool">',
  '##INFO=<ID=GVI_CAND_GENE,Number=1,Type=Integer,Description="Distinct samples minus one sharing gene_id across all pools">',
  '##INFO=<ID=GVI_GENE_HOM_RATIO,Number=1,Type=Float,Description="Fraction of homozygous hits for this gene">',
  '##INFO=<ID=GVI_FLAGGED,Number=0,Type=Flag,Description="Variant gene appears in flagged-genes workbook">',
  '##INFO=<ID=GVI_CATEGORY,Number=.,Type=String,Description="GVI summary classification(s): Background, Candidate_Positional, Candidate_Gene, Flagged_Gene">',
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
}

function normChrom(chrom: string): string {
  return chrom.startsWith("chr") ? chrom : `chr${chrom}`;
}

function categoriesFor(a: VariantAnno): string[] {
  const cats: string[] = [];
  if (a.background > 0) cats.push("Background");
  if (a.candPos > 0 && a.background === 0) cats.push("Candidate_Positional");
  if (a.candGene > 0 && a.background === 0) cats.push("Candidate_Gene");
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
    }
  }

  // 2. Merge upstream header lines and sample order
  const mergedHeaderLines: string[] = ["##fileformat=VCFv4.2"];
  const seenLines = new Set<string>(mergedHeaderLines);
  const contigOrder: string[] = [];
  const mergedSamples: string[] = [];

  for (const prov of provenance) {
    for (const rawLine of prov.headerLines) {
      if (rawLine.startsWith("##fileformat=")) continue;
      let line = rawLine;
      if (rawLine.startsWith("##contig=<")) {
        line = rawLine.replace(/ID=([^,>]+)/, (_m, id: string) => {
          const cid = normChrom(id);
          if (!contigOrder.includes(cid)) contigOrder.push(cid);
          return `ID=${cid}`;
        });
      }
      if (!seenLines.has(line)) {
        seenLines.add(line);
        mergedHeaderLines.push(line);
      }
    }
    for (const sample of prov.samples) {
      if (!mergedSamples.includes(sample)) mergedSamples.push(sample);
    }
  }

  for (const gviLine of GVI_INFO_HEADERS) {
    if (!seenLines.has(gviLine)) {
      seenLines.add(gviLine);
      mergedHeaderLines.push(gviLine);
    }
  }

  const utcNow = new Date().toISOString().replace(/\.\d{3}Z$/, "Z");
  const version = options.version ?? "0.2.0";
  const pools = Array.from(new Set(provenance.map((p) => p.pool))).join(",");
  const sources = provenance.map((p) => p.filename.split(/[\\/]/).pop() ?? p.filename).join(",");
  const filters =
    options.filterNames && options.filterNames.length > 0
      ? options.filterNames.join(";").replace(/"/g, "'")
      : "none";
  mergedHeaderLines.push(
    `##gene_variant_identifier=<Version="${version}",Date="${utcNow}",Pools="${pools}",Sources="${sources}",Filters="${filters}">`,
  );

  // 3. Merge matching source VCF records across pools
  interface MergedRecord {
    base: RawVcfRecord;
    infoParts: Map<string, string | true>;
    samples: Record<string, string>;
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

      const recKey = `${rec.normChrom}\0${rec.pos}\0${rec.ref}\0${rec.alts.join(",")}`;
      let entry = merged.get(recKey);
      if (!entry) {
        entry = {
          base: rec,
          infoParts: new Map(Object.entries(rec.infoMap)),
          samples: {},
          annos: [],
        };
        merged.set(recKey, entry);
      } else {
        for (const [k, v] of Object.entries(rec.infoMap)) {
          if (!entry.infoParts.has(k)) entry.infoParts.set(k, v);
        }
      }
      entry.annos.push(...matchedAnnos);
      for (const [s, val] of Object.entries(rec.sampleValues)) {
        entry.samples[s] = val;
      }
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
    };

    const infoEntries: string[] = [];
    for (const [k, v] of entry.infoParts.entries()) {
      infoEntries.push(v === true ? k : `${k}=${v}`);
    }
    if (combined.pools.length > 0) infoEntries.push(`GVI_POOL=${combined.pools.join(",")}`);
    infoEntries.push(`GVI_BACKGROUND=${combined.background}`);
    infoEntries.push(`GVI_CAND_POS=${combined.candPos}`);
    infoEntries.push(`GVI_CAND_GENE=${combined.candGene}`);
    if (combined.homRatio !== null) {
      infoEntries.push(`GVI_GENE_HOM_RATIO=${Number(combined.homRatio.toFixed(6))}`);
    }
    if (combined.flagged) infoEntries.push("GVI_FLAGGED");
    infoEntries.push(`GVI_CATEGORY=${categoriesFor(combined).join(",")}`);

    const fmt = entry.base.formatRaw || "GT";
    const sampleCols = mergedSamples.map((s) => entry.samples[s] ?? "./.");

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
  return options.gzip ? gzipSync(vcfBytes) : vcfBytes;
}
