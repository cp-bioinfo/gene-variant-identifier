/**
 * Canonical column schema, input aliases, and sorting helpers mirroring `src/gvi/columns.py`.
 */

export type ColumnDtype = "category" | "int64" | "float64" | "object";

export interface ColumnMeta {
  readonly key: string;
  readonly title: string;
  readonly dtype: ColumnDtype;
  readonly alternates: readonly string[];
  readonly xlsxNumFormat: string | null;
  readonly naFill: string | number | null;
}

export const OBJECT_DEFAULT = "";
export const INT64_DEFAULT = -1;
export const FLOAT64_DEFAULT = -1.0;

export const DEFAULT_HOM_VALUE = "Hom";
export const DEFAULT_GENE_ID_PATTERN = "^AT(?:[1-5]|M|C)G[0-9]{5}(?:\\.[0-9]+)?$";

export const GENE_ID_PRESETS: ReadonlyArray<{
  readonly id: string;
  readonly label: string;
  readonly pattern: string;
}> = [
  {
    id: "arabidopsis",
    label: "Arabidopsis thaliana (AT*G*****)",
    pattern: DEFAULT_GENE_ID_PATTERN,
  },
  {
    id: "mouse_ensembl",
    label: "Mouse Ensembl (ENSMUSG...)",
    pattern: "^ENSMUSG[0-9]{11}(?:\\.[0-9]+)?$",
  },
  {
    id: "mouse_mgi",
    label: "Mouse MGI (MGI:#####)",
    pattern: "^MGI:[0-9]+$",
  },
  {
    id: "ensembl",
    label: "Ensembl Any Species (ENS*G...)",
    pattern: "^ENS[A-Z]*G[0-9]+(?:\\.[0-9]+)?$",
  },
  {
    id: "hgnc",
    label: "Human HGNC Symbols",
    pattern: "^[A-Z][A-Z0-9-]{1,19}$",
  },
  {
    id: "drosophila",
    label: "Drosophila (FBgn#######)",
    pattern: "^FBGN[0-9]{7}$",
  },
  {
    id: "celegans",
    label: "C. elegans (WBGene########)",
    pattern: "^WBGENE[0-9]{8}$",
  },
  {
    id: "yeast",
    label: "Budding Yeast (Y[A-P][LR]###[CW])",
    pattern: "^Y[A-P][LR][0-9]{3}[CW](?:-[A-Z])?$",
  },
  {
    id: "zebrafish",
    label: "Zebrafish (ZDB-GENE-...)",
    pattern: "^ZDB-GENE-[0-9]{6}-[0-9]+$",
  },
  {
    id: "any",
    label: "Accept Any Non-Empty Gene ID",
    pattern: "",
  },
];

export const COL = {
  chromo: "chromo",
  pos: "pos",
  ref: "ref",
  change: "change",
  change_type: "change_type",
  hh: "hh",
  qual: "qual",
  cov: "cov",
  warns: "warns",
  errors: "errors",
  gene_id: "gene_id",
  gene_name: "gene_name",
  gene_coding: "gene_coding",
  bio_type: "bio_type",
  transcript_id: "transcript_id",
  exon_id: "exon_id",
  exon_rank: "exon_rank",
  effect: "effect",
  effect_impact: "effect_impact",
  functional_class: "functional_class",
  aa_diff: "aa_diff",
  codon_diff: "codon_diff",
  codon_num: "codon_num",
  codon_deg: "codon_deg",
  cds_size: "cds_size",
  codon_circa: "codon_circa",
  aa_circa: "aa_circa",
  custom_int_id: "custom_int_id",
  pool: "pool",
  sample: "sample",
  multi_isoform_impacts: "multi_isoform_impacts",
  background: "background",
  cand_pos: "cand_pos",
  cand_gene: "cand_gene",
  cand_gene_hom_ratio: "cand_gene_hom_ratio",
  flagged_gene: "flagged_gene",
} as const;

const META_LIST: readonly ColumnMeta[] = [
  { key: COL.chromo, title: "Chromo", dtype: "category", alternates: ["CHROM"], xlsxNumFormat: null, naFill: null },
  { key: COL.pos, title: "Position", dtype: "int64", alternates: ["POS"], xlsxNumFormat: null, naFill: INT64_DEFAULT },
  { key: COL.ref, title: "Reference", dtype: "category", alternates: ["REF"], xlsxNumFormat: null, naFill: null },
  { key: COL.change, title: "Change", dtype: "category", alternates: ["ALT"], xlsxNumFormat: null, naFill: null },
  { key: COL.change_type, title: "Change_type", dtype: "category", alternates: [], xlsxNumFormat: null, naFill: null },
  { key: COL.hh, title: "Homozygous", dtype: "category", alternates: [], xlsxNumFormat: null, naFill: null },
  { key: COL.qual, title: "Quality", dtype: "float64", alternates: ["QUAL"], xlsxNumFormat: null, naFill: FLOAT64_DEFAULT },
  { key: COL.cov, title: "Coverage", dtype: "int64", alternates: [], xlsxNumFormat: null, naFill: INT64_DEFAULT },
  { key: COL.warns, title: "Warnings", dtype: "object", alternates: ["WARNINGS"], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.errors, title: "Errors", dtype: "object", alternates: ["ERRORS"], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.gene_id, title: "Gene_ID", dtype: "object", alternates: [], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.gene_name, title: "Gene_name", dtype: "object", alternates: ["Gene_Name"], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.gene_coding, title: "Gene_Coding", dtype: "object", alternates: [], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.bio_type, title: "Bio_type", dtype: "object", alternates: ["Transcript_BioType"], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.transcript_id, title: "Transcript_ID", dtype: "object", alternates: ["Trancript_ID"], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.exon_id, title: "Exon_ID", dtype: "object", alternates: ["Exon"], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.exon_rank, title: "Exon_Rank", dtype: "int64", alternates: [], xlsxNumFormat: null, naFill: INT64_DEFAULT },
  { key: COL.effect, title: "Effect", dtype: "object", alternates: [], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.effect_impact, title: "Effect_Impact", dtype: "object", alternates: [], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.functional_class, title: "Functional_Class", dtype: "object", alternates: [], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.aa_diff, title: "old_AA/new_AA", dtype: "object", alternates: ["Amino_Acid_change"], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.codon_diff, title: "Old_codon/New_codon", dtype: "object", alternates: ["Codon_Change"], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.codon_num, title: "Codon_Num(CDS)", dtype: "int64", alternates: [], xlsxNumFormat: null, naFill: INT64_DEFAULT },
  { key: COL.codon_deg, title: "Codon_Degeneracy", dtype: "object", alternates: [], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.cds_size, title: "CDS_size", dtype: "object", alternates: [], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.codon_circa, title: "Codons_around", dtype: "object", alternates: [], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.aa_circa, title: "AAs_around", dtype: "object", alternates: [], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.custom_int_id, title: "Custom_interval_ID", dtype: "object", alternates: [], xlsxNumFormat: null, naFill: OBJECT_DEFAULT },
  { key: COL.pool, title: "Pool", dtype: "category", alternates: [], xlsxNumFormat: null, naFill: null },
  { key: COL.sample, title: "Sample", dtype: "category", alternates: [], xlsxNumFormat: null, naFill: null },
  { key: COL.multi_isoform_impacts, title: "Multiple Isoform Impacts", dtype: "object", alternates: [], xlsxNumFormat: null, naFill: "N" },
  { key: COL.background, title: "Background", dtype: "int64", alternates: [], xlsxNumFormat: null, naFill: INT64_DEFAULT },
  { key: COL.cand_pos, title: "Candidate Functional Sibling/Clone", dtype: "int64", alternates: [], xlsxNumFormat: null, naFill: INT64_DEFAULT },
  { key: COL.cand_gene, title: "Candidate Enriched Allele", dtype: "int64", alternates: [], xlsxNumFormat: null, naFill: INT64_DEFAULT },
  { key: COL.cand_gene_hom_ratio, title: "Gene Hit Homozygosity", dtype: "float64", alternates: [], xlsxNumFormat: "0%", naFill: FLOAT64_DEFAULT },
  { key: COL.flagged_gene, title: "Flagged Gene", dtype: "int64", alternates: [], xlsxNumFormat: null, naFill: INT64_DEFAULT },
];

export const COLUMNS: Readonly<Record<string, ColumnMeta>> = Object.fromEntries(
  META_LIST.map((meta) => [meta.key, meta]),
);

export const COLUMN_KEYS: readonly string[] = META_LIST.map((meta) => meta.key);

export const INPUT_SELECTABLE_COLUMNS: readonly ColumnMeta[] = META_LIST.slice(0, 28);

export const OUTPUT_NAMES: Readonly<Record<string, string>> = Object.fromEntries(
  META_LIST.map((meta) => [meta.key, meta.title]),
);

const LOOKUP = new Map<string, string>();
for (const meta of META_LIST) {
  LOOKUP.set(meta.key, meta.key);
  LOOKUP.set(meta.title, meta.key);
  for (const alt of meta.alternates) {
    LOOKUP.set(alt, meta.key);
  }
}

export function normalizeColumns(rawColumns: readonly string[]): (string | null)[] {
  return rawColumns.map((col) => LOOKUP.get(col) ?? null);
}

export function outputColumnTitle(key: string): string {
  return Object.hasOwn(OUTPUT_NAMES, key) ? OUTPUT_NAMES[key] : key;
}

/**
 * Natural sort comparator mirroring Python `natsort.natsorted` for pool directory names.
 */
export function natsortCompare(a: string, b: string): number {
  const tokenRe = /(\d+|\D+)/g;
  const partsA = a.match(tokenRe) ?? [a];
  const partsB = b.match(tokenRe) ?? [b];
  const len = Math.min(partsA.length, partsB.length);
  for (let i = 0; i < len; i++) {
    const pa = partsA[i];
    const pb = partsB[i];
    if (pa === pb) continue;
    const numA = /^\d+$/.test(pa);
    const numB = /^\d+$/.test(pb);
    if (numA && numB) {
      const diff = Number(pa) - Number(pb);
      if (diff !== 0) return diff;
    }
    if (pa < pb) return -1;
    if (pa > pb) return 1;
  }
  return partsA.length - partsB.length;
}

/**
 * Standard lexical (code-point) comparator matching pandas `union_categoricals(..., sort_categories=True)`.
 */
export function lexicalCompare(a: string, b: string): number {
  if (a < b) return -1;
  if (a > b) return 1;
  return 0;
}

export type CellValue = string | number | boolean | null;
export type VariantRow = Record<string, CellValue>;
