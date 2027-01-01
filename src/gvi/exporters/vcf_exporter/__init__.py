"""Provenance-preserving VCF / VCF.GZ / BCF exporter built on pysam."""

from __future__ import annotations

import datetime
import logging
import math
import os
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import pandas as pd
from pysam import VariantFile, VariantHeader

from gvi import columns as c
from gvi.protocols import VcfSourceProvenance

logger = logging.getLogger(__name__)

_FORMAT_MODES = {
    "vcf": "w",
    "vcf.gz": "wz",
    "bcf": "wb",
}

_GVI_INFO_DEFINITIONS = (
    ("GVI_POOL", ".", "String", "Pool(s) containing this variant"),
    (
        "GVI_BACKGROUND",
        1,
        "Integer",
        "Distinct pools minus one sharing canonical (chrom, pos, ref, alt)",
    ),
    (
        "GVI_CAND_POS",
        1,
        "Integer",
        "Candidate Functional Sibling/Clone count: distinct samples minus one sharing canonical (pool, chrom, pos, ref, alt) within pool",
    ),
    (
        "GVI_CAND_GENE",
        1,
        "Integer",
        "Candidate Enriched Allele count: distinct non-background samples minus one sharing gene_id across all pools",
    ),
    ("GVI_GENE_HOM_RATIO", 1, "Float", "Fraction of non-background homozygous hits for this gene"),
    ("GVI_FLAGGED", 0, "Flag", "Variant gene appears in flagged-genes workbook"),
    (
        "GVI_MULTI_ISOFORM_IMPACT",
        1,
        "String",
        "Whether multiple distinct isoform impacts exist for this allele (Y/N)",
    ),
    (
        "GVI_CATEGORY",
        ".",
        "String",
        "GVI summary classification(s): Background, Candidate_Functional_Sibling_Clone, Candidate_Enriched_Allele, Flagged_Gene",
    ),
)

_SUMMARY_TITLES = {
    c.COLUMNS[c.background].title,
    c.COLUMNS[c.cand_pos].title,
    c.COLUMNS[c.cand_gene].title,
    c.COLUMNS[c.flagged_gene].title,
}


@dataclass
class _VariantAnnotation:
    pools: list[str] = field(default_factory=list)
    background: int = 0
    cand_pos: int = 0
    cand_gene: int = 0
    hom_ratio: float | None = None
    flagged: bool = False
    multi_isoform: bool = False

    def categories(self) -> list[str]:
        cats: list[str] = []
        if self.background > 0:
            cats.append("Background")
        if self.cand_pos > 0 and self.background == 0:
            cats.append("Candidate_Functional_Sibling_Clone")
        if self.cand_gene > 0 and self.background == 0:
            cats.append("Candidate_Enriched_Allele")
        if self.flagged and self.background == 0:
            cats.append("Flagged_Gene")
        return cats or ["Unclassified"]


def _norm_chrom(chrom: str) -> str:
    return chrom if chrom.startswith("chr") else f"chr{chrom}"


def _infer_output_path(basename: str, output_format: str) -> tuple[str, str]:
    lower = basename.lower()
    for fmt in ("vcf.gz", "vcf", "bcf"):
        suffix = f".{fmt}"
        if lower.endswith(suffix):
            return basename, fmt

    fmt = output_format.strip().lower()
    if fmt not in _FORMAT_MODES:
        raise ValueError(
            f"Unsupported VCF output format {output_format!r}. Use vcf, vcf.gz, or bcf."
        )
    now = datetime.datetime.now().strftime("%Y-%m-%d_%H%M%S")
    return f"{basename}.{now}.{fmt}", fmt


def _collect_variant_annotations(
    dataframes: Mapping[str, pd.DataFrame],
) -> dict[tuple[str, int, str, str], _VariantAnnotation]:
    annotations: dict[tuple[str, int, str, str], _VariantAnnotation] = {}
    pool_sheets = [
        (name, df)
        for name, df in dataframes.items()
        if name not in _SUMMARY_TITLES and not df.empty
    ]
    source_sheets = (
        pool_sheets
        if pool_sheets
        else [(name, df) for name, df in dataframes.items() if not df.empty]
    )

    for sheet_name, df in source_sheets:
        required = {c.chromo, c.pos, c.ref, c.change}
        if not required.issubset(df.columns):
            continue
        has_bg = c.background in df.columns
        has_cp = c.cand_pos in df.columns
        has_cg = c.cand_gene in df.columns
        has_hr = c.cand_gene_hom_ratio in df.columns
        has_fl = c.flagged_gene in df.columns
        has_mi = c.multi_isoform_impacts in df.columns
        has_pool = c.pool in df.columns

        for row in df.to_dict(orient="records"):
            key = (
                _norm_chrom(str(row[c.chromo])),
                int(row[c.pos]),
                str(row[c.ref]),
                str(row[c.change]),
            )
            entry = annotations.setdefault(key, _VariantAnnotation())
            pool_label = str(row[c.pool]) if has_pool else sheet_name
            if pool_label not in _SUMMARY_TITLES and pool_label not in entry.pools:
                entry.pools.append(pool_label)
            if has_bg:
                entry.background = max(entry.background, int(row[c.background]))
            if has_cp:
                entry.cand_pos = max(entry.cand_pos, int(row[c.cand_pos]))
            if has_cg:
                entry.cand_gene = max(entry.cand_gene, int(row[c.cand_gene]))
            if has_hr:
                val = row[c.cand_gene_hom_ratio]
                if val is not None and not (isinstance(val, float) and math.isnan(val)):
                    entry.hom_ratio = float(val)
            if has_fl and bool(row[c.flagged_gene]):
                entry.flagged = True
            if has_mi and str(row[c.multi_isoform_impacts]).strip().upper() == "Y":
                entry.multi_isoform = True

    return annotations


def _build_merged_header(
    provenance: Sequence[VcfSourceProvenance],
    run_metadata: Mapping[str, Any],
) -> tuple[VariantHeader, list[str]]:
    header = VariantHeader()
    seen_contigs: set[str] = set()
    seen_filters: set[str] = set()
    seen_infos: set[str] = set()
    seen_formats: set[str] = set()
    seen_generic_lines: set[str] = set()
    samples: list[str] = []

    for prov in provenance:
        with VariantFile(prov.path) as src:
            src_hdr = src.header
            for rec in src_hdr.records:
                rec_type = rec.type
                if rec_type == "CONTIG":
                    cid = _norm_chrom(str(rec["ID"]))
                    if cid not in seen_contigs:
                        length = rec.get("length")
                        if length is not None:
                            header.contigs.add(cid, length=int(length))
                        else:
                            header.contigs.add(cid)
                        seen_contigs.add(cid)
                elif rec_type == "FILTER":
                    fid = str(rec["ID"])
                    if fid not in seen_filters and fid not in header.filters:
                        desc = str(rec.get("Description", "")).strip('"')
                        header.filters.add(fid, None, None, desc)
                        seen_filters.add(fid)
                elif rec_type == "INFO":
                    iid = str(rec["ID"])
                    if iid not in seen_infos and iid not in header.info:
                        desc = str(rec.get("Description", "")).strip('"')
                        header.info.add(iid, rec["Number"], rec["Type"], desc)
                        seen_infos.add(iid)
                elif rec_type == "FORMAT":
                    fmt_id = str(rec["ID"])
                    if fmt_id not in seen_formats and fmt_id not in header.formats:
                        desc = str(rec.get("Description", "")).strip('"')
                        header.formats.add(fmt_id, rec["Number"], rec["Type"], desc)
                        seen_formats.add(fmt_id)
                elif rec_type == "GENERIC":
                    if rec.key == "fileformat":
                        continue
                    line = str(rec).strip()
                    if line and line not in seen_generic_lines:
                        header.add_line(line)
                        seen_generic_lines.add(line)

            for sample in src_hdr.samples:
                sample_name = str(sample)
                if sample_name not in samples:
                    samples.append(sample_name)

    for info_id, number, info_type, description in _GVI_INFO_DEFINITIONS:
        if info_id not in header.info:
            header.info.add(info_id, number, info_type, description)

    utc_now = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    version = str(run_metadata.get("version", "unknown"))
    pools = ",".join(dict.fromkeys(p.pool for p in provenance))
    sources = ",".join(os.path.basename(p.path) for p in provenance)
    filters = str(run_metadata.get("filters", "none")).replace('"', "'")
    header.add_meta(
        "gene_variant_identifier",
        items=[
            ("Version", version),
            ("Date", utc_now),
            ("Pools", pools),
            ("Sources", sources),
            ("Filters", filters),
        ],
    )

    for sample_name in samples:
        header.add_sample(sample_name)

    return header, samples


class VcfExporter:
    """Export analyzed VCF variants while carrying forward full upstream VCF provenance."""

    def __init__(
        self,
        basename: str,
        *,
        output_format: str = "vcf",
        provenance: Sequence[VcfSourceProvenance] = (),
        run_metadata: Mapping[str, Any] | None = None,
    ) -> None:
        self.basename = basename
        self.output_format = output_format
        self.provenance: list[VcfSourceProvenance] = list(provenance)
        self.run_metadata: dict[str, Any] = dict(run_metadata) if run_metadata else {}

    def set_provenance(
        self,
        provenance: Sequence[VcfSourceProvenance],
        run_metadata: Mapping[str, Any] | None = None,
    ) -> None:
        self.provenance = list(provenance)
        if run_metadata is not None:
            self.run_metadata = dict(run_metadata)

    def export(self, dataframes: Mapping[str, pd.DataFrame]) -> str:
        if not self.provenance:
            raise ValueError(
                "VCF export requires VCF inputs to preserve source VCF headers, "
                "contigs, and genotype fields."
            )

        t0 = time.perf_counter()
        outfile, fmt = _infer_output_path(self.basename, self.output_format)
        mode = _FORMAT_MODES[fmt]

        annotations = _collect_variant_annotations(dataframes)
        header, merged_samples = _build_merged_header(self.provenance, self.run_metadata)
        contig_order = {str(contig): idx for idx, contig in enumerate(header.contigs)}

        # Collect source records keyed by (canonical_chrom, pos, ref, alts_tuple) so
        # variants shared across pools merge their sample calls cleanly into one VCF record.
        merged_records: dict[tuple[str, int, str, tuple[str, ...]], dict[str, Any]] = {}

        for prov in self.provenance:
            with VariantFile(prov.path) as src:
                for rec in src:
                    if not rec.alts or rec.ref is None:
                        continue
                    chrom = _norm_chrom(rec.chrom)
                    ref = rec.ref
                    matched_annos = [
                        annotations[(chrom, rec.pos, ref, alt)]
                        for alt in rec.alts
                        if (chrom, rec.pos, ref, alt) in annotations
                    ]
                    if not matched_annos:
                        continue

                    alts_tuple = tuple(str(a) for a in rec.alts)
                    rec_key = (chrom, rec.pos, ref, alts_tuple)
                    bucket = merged_records.get(rec_key)
                    if bucket is None:
                        bucket = {
                            "chrom": chrom,
                            "pos": rec.pos,
                            "id": rec.id,
                            "ref": ref,
                            "alts": alts_tuple,
                            "qual": rec.qual,
                            "filters": list(rec.filter.keys()),
                            "info": dict(rec.info.items()),
                            "samples": {},
                            "annos": [],
                        }
                        merged_records[rec_key] = bucket
                    else:
                        # Merge non-overlapping upstream INFO keys from additional source files
                        for info_key, info_val in rec.info.items():
                            if info_key not in bucket["info"]:
                                bucket["info"][info_key] = info_val

                    bucket["annos"].extend(matched_annos)
                    for sample_name in rec.samples:
                        sample_data = rec.samples[sample_name]
                        bucket["samples"][str(sample_name)] = {
                            fmt_key: sample_data[fmt_key] for fmt_key in sample_data
                        }

        # Synthesize missing ##contig headers for contig-less core-facility VCFs so
        # pysam/htslib record creation and tabix coordinate sorting always succeed.
        for chrom in sorted({k[0] for k in merged_records}):
            if chrom not in header.contigs:
                header.contigs.add(chrom)
                contig_order[chrom] = len(contig_order)

        sorted_keys = sorted(
            merged_records.keys(),
            key=lambda k: (contig_order.get(k[0], len(contig_order)), k[1], k[2], k[3]),
        )

        with VariantFile(outfile, mode, header=header) as vcf_out:
            for key in sorted_keys:
                bucket = merged_records[key]
                out_rec = vcf_out.new_record(
                    contig=bucket["chrom"],
                    start=bucket["pos"] - 1,
                    alleles=(bucket["ref"], *bucket["alts"]),
                    id=bucket["id"],
                    qual=bucket["qual"],
                    filter=bucket["filters"] or ["PASS"],
                )

                for info_key, info_val in bucket["info"].items():
                    if info_key in header.info:
                        out_rec.info[info_key] = info_val

                annos: list[_VariantAnnotation] = bucket["annos"]
                pools = list(dict.fromkeys(p for a in annos for p in a.pools))
                bg = max(a.background for a in annos)
                cp = max(a.cand_pos for a in annos)
                cg = max(a.cand_gene for a in annos)
                flagged = any(a.flagged for a in annos)
                multi_isoform = any(a.multi_isoform for a in annos)
                ratios = [a.hom_ratio for a in annos if a.hom_ratio is not None]
                combined_anno = _VariantAnnotation(
                    pools=pools,
                    background=bg,
                    cand_pos=cp,
                    cand_gene=cg,
                    hom_ratio=ratios[0] if ratios else None,
                    flagged=flagged,
                    multi_isoform=multi_isoform,
                )

                if pools:
                    out_rec.info["GVI_POOL"] = tuple(pools)
                out_rec.info["GVI_BACKGROUND"] = bg
                out_rec.info["GVI_CAND_POS"] = cp
                out_rec.info["GVI_CAND_GENE"] = cg
                if combined_anno.hom_ratio is not None:
                    out_rec.info["GVI_GENE_HOM_RATIO"] = round(combined_anno.hom_ratio, 6)
                if flagged:
                    out_rec.info["GVI_FLAGGED"] = True
                out_rec.info["GVI_MULTI_ISOFORM_IMPACT"] = "Y" if multi_isoform else "N"
                out_rec.info["GVI_CATEGORY"] = tuple(combined_anno.categories())

                for sample_name in merged_samples:
                    sample_fields = bucket["samples"].get(sample_name)
                    if sample_fields:
                        for fmt_key, fmt_val in sample_fields.items():
                            if fmt_key in header.formats:
                                out_rec.samples[sample_name][fmt_key] = fmt_val
                    elif "GT" in header.formats:
                        out_rec.samples[sample_name]["GT"] = (None, None)

                vcf_out.write(out_rec)

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        logger.info(
            "VCF export (%s) wrote %d records in %.1f ms", outfile, len(sorted_keys), elapsed_ms
        )
        return outfile
