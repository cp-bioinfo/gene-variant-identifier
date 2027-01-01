from __future__ import annotations

import contextlib
import logging
import re
import time
from collections.abc import Sequence
from typing import Any

import pandas as pd
from pysam import VariantFile

from gvi import columns as c
from gvi.filters import BooleanFilterTree
from gvi.protocols import VcfSourceProvenance

logger = logging.getLogger(__name__)

info_list_regex = re.compile(r"^.*: \'(.+)\'\s*$")
info_list_sep_regex = re.compile(r"[|(]")

gene_id_regex = c.DEFAULT_GENE_ID_REGEX

_IMPACT_RANK: dict[str, int] = {
    "HIGH": 0,
    "MODERATE": 1,
    "LOW": 2,
    "MODIFIER": 3,
}


class VcfImporter:
    def __init__(
        self,
        data_filter: BooleanFilterTree | None = None,
        select: Sequence[str] | None = None,
        gene_id_pattern: str | re.Pattern[str] | None = gene_id_regex,
    ) -> None:
        self._filter = data_filter
        self._select = list(select) if select is not None else None
        if isinstance(gene_id_pattern, str):
            self._gene_id_regex: re.Pattern[str] | None = (
                re.compile(gene_id_pattern) if gene_id_pattern else None
            )
        else:
            self._gene_id_regex = gene_id_pattern
        self.provenance: list[VcfSourceProvenance] = []

    @staticmethod
    def capture_provenance(
        pool_dir: str, filename: str, vcf_in: VariantFile
    ) -> VcfSourceProvenance:
        header = vcf_in.header
        return VcfSourceProvenance(
            pool=pool_dir,
            path=filename,
            header_text=str(header),
            contigs=tuple(str(k) for k in header.contigs),
            info_ids=tuple(str(k) for k in header.info),
            format_ids=tuple(str(k) for k in header.formats),
            filter_ids=tuple(str(k) for k in header.filters),
            samples=tuple(str(s) for s in header.samples),
        )

    @classmethod
    def can_load(cls, filename: str) -> bool:
        vcf_in = None
        # noinspection PyBroadException
        try:
            vcf_in = VariantFile(filename)
            len(vcf_in.header.info)
        except ValueError:
            return False
        except OSError:
            return False
        except Exception:
            return False
        finally:
            if vcf_in:
                with contextlib.suppress(Exception):
                    vcf_in.close()
        return True

    def import_as_dataframe(self, pool_dir: str, filename: str) -> pd.DataFrame | None:
        t0 = time.perf_counter()
        vcf_in = VariantFile(filename)
        try:
            source_provenance = self.capture_provenance(pool_dir, filename, vcf_in)
            type_info_keys = ["TYPE", "VARTYPE"]
            type_info_key = None
            for _id in type_info_keys:
                if _id in vcf_in.header.info:
                    type_info_key = _id

            if not type_info_key:
                logger.warning(
                    "cannot find Variant Type (TYPE/VARTYPE) in vcf header, skipping: %s", filename
                )
                return None

            hom_info_keys = ["HOM"]
            hom_info_key = None
            for _id in hom_info_keys:
                if _id in vcf_in.header.info:
                    hom_info_key = _id

            has_format_gt = "GT" in vcf_in.header.formats
            if not hom_info_key and not has_format_gt:
                logger.warning(
                    "cannot find FORMAT/GT or INFO/HOM in vcf header, skipping: %s", filename
                )
                return None

            eff_info_keys = ["EFF", "ANN"]
            eff_info = None
            eff_info_key = None
            for _id in eff_info_keys:
                if _id in vcf_in.header.info:
                    eff_info_key = _id
                    eff_info = vcf_in.header.info.get(eff_info_key)
                    break

            if not eff_info:
                logger.warning("cannot find snpEff effects in vcf file, skipping: %s", filename)
                return None

            desc = eff_info.description or ""
            desc_match = info_list_regex.match(desc)

            if not desc_match:
                logger.warning("unable to load vcf snpEff effect fields, skipping: %s", filename)
                return None

            eff_fields = [s.strip(" ][)") for s in info_list_sep_regex.split(desc_match[1])]

            num_eff_field = len(eff_fields)

            if not eff_fields:
                logger.warning("unable to parse vcf snpEff effect fields, skipping: %s", filename)
                return None

            impact_idx: int | None = None
            effect_idx: int | None = None
            for field_i, field_name in enumerate(eff_fields):
                norm_field = c.LOOKUP.get(field_name)
                if impact_idx is None and (
                    norm_field == c.effect_impact or field_name.lower() == "annotation_impact"
                ):
                    impact_idx = field_i
                if effect_idx is None and (
                    norm_field == c.effect or field_name.lower() == "annotation"
                ):
                    effect_idx = field_i

            def _parse_effect_entry(entry: str) -> list[str | None]:
                a: list[str | None] = [
                    s.strip(" )") or None for s in info_list_sep_regex.split(entry)
                ]
                if len(a) < num_eff_field:
                    a.extend([None] * (num_eff_field - len(a)))
                elif len(a) > num_eff_field:
                    a = a[:num_eff_field]
                return a

            def split_effects(eff, alt=None) -> tuple[list[str | None], str]:
                if not eff:
                    return [None] * num_eff_field, "N"
                candidates = list(eff)
                if alt is not None and len(candidates) > 1:
                    alt_prefix = f"{alt}|"
                    alt_matches = [entry for entry in candidates if entry.startswith(alt_prefix)]
                    if alt_matches:
                        candidates = alt_matches
                parsed = [_parse_effect_entry(entry) for entry in candidates]

                signatures: set[tuple[str, str]] = set()
                for fields in parsed:
                    imp_s = (
                        (fields[impact_idx] or "").strip().upper()
                        if impact_idx is not None
                        else ""
                    )
                    eff_s = (
                        (fields[effect_idx] or "").strip().upper()
                        if effect_idx is not None
                        else ""
                    )
                    if imp_s or eff_s:
                        signatures.add((imp_s, eff_s))
                has_multi_isoform = "Y" if len(signatures) > 1 else "N"

                if impact_idx is not None and len(parsed) > 1:

                    def _severity(fields: list[str | None]) -> int:
                        raw_imp = fields[impact_idx]
                        return _IMPACT_RANK.get(raw_imp.upper(), 4) if raw_imp else 4

                    return min(parsed, key=_severity), has_multi_isoform
                return parsed[0], has_multi_isoform

            raw_columns = [
                c.chromo,
                c.pos,
                c.ref,
                c.change,
                c.change_type,
                c.hh,
                *eff_fields,
                c.multi_isoform_impacts,
                c.sample,
            ]

            def _resolve_type(raw_types, idx):
                if raw_types is None:
                    return "UNKNOWN"
                if isinstance(raw_types, str):
                    return raw_types.upper()
                if idx < len(raw_types):
                    return str(raw_types[idx]).upper()
                return str(raw_types[-1]).upper() if raw_types else "UNKNOWN"

            assert eff_info_key is not None

            def row_gen():
                for rec in vcf_in:
                    alts = rec.alts
                    if not alts:
                        logger.debug(
                            "skipping VCF record with no ALT alleles at %s:%s", rec.chrom, rec.pos
                        )
                        continue
                    chrom = rec.chrom if rec.chrom.startswith("chr") else f"chr{rec.chrom}"
                    pos = rec.pos
                    ref = rec.ref
                    raw_types = rec.info.get(type_info_key)
                    raw_eff = rec.info.get(eff_info_key)
                    info_hh = (
                        "Hom" if (hom_info_key is not None and rec.info.get(hom_info_key)) else "Het"
                    )
                    num_samples = len(rec.samples)
                    for i, alt in enumerate(alts):
                        alt_idx = i + 1
                        _type = _resolve_type(raw_types, i)
                        effects, multi_isoform = split_effects(raw_eff, alt=alt)
                        for sample in rec.samples:
                            sample_data = rec.samples[sample]
                            if has_format_gt and "GT" in sample_data:
                                gt = sample_data["GT"]
                                called = [a for a in gt if a is not None] if gt else []
                                if called:
                                    if alt_idx not in called:
                                        continue
                                    hh = "Hom" if all(a == alt_idx for a in called) else "Het"
                                elif hom_info_key is not None and num_samples == 1:
                                    hh = info_hh
                                else:
                                    continue
                            else:
                                hh = info_hh
                            yield (
                                chrom,
                                pos,
                                ref,
                                alt,
                                _type,
                                hh,
                                *effects,
                                multi_isoform,
                                sample,
                            )

            normalized_columns = c.normalize(raw_columns)
            resolved_columns = []
            seen_columns: set[str] = set()
            for raw_col, norm_col in zip(raw_columns, normalized_columns, strict=True):
                col_name = norm_col if norm_col is not None else raw_col
                if col_name in seen_columns:
                    col_name = raw_col
                seen_columns.add(col_name)
                resolved_columns.append(col_name)

            df = pd.DataFrame(row_gen(), columns=resolved_columns)
            for col in resolved_columns:
                if col not in c.COLUMNS:
                    continue
                col_meta = c.COLUMNS[col]
                if col_meta.na_fill is not None:
                    if col_meta.dtype in (c.INT64, c.FLOAT64):
                        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(col_meta.na_fill)
                    else:
                        df[col] = df[col].fillna(col_meta.na_fill)
                df[col] = df[col].astype(col_meta.dtype)
        finally:
            vcf_in.close()

        self.provenance.append(source_provenance)

        if c.gene_id not in df.columns:
            gene_id_candidates: dict[str, dict[str, Any]] = {}
            pattern = self._gene_id_regex

            if c.gene_name in df.columns:
                series = df[c.gene_name].astype(str).str.upper().str.strip()
                num_gene_ids_in_gene_name_col = (
                    int(series.str.match(pattern).sum())
                    if pattern is not None
                    else int((series != "").sum())
                )

                gene_id_candidates[c.gene_name] = {
                    "method": "copied",
                    "matches": num_gene_ids_in_gene_name_col,
                    "column": df[c.gene_name],
                }

            if c.transcript_id in df.columns:
                maybe_gene_ids_from_transcript_ids = (
                    df[c.transcript_id].astype(str).str.split(".").str[0]
                )
                series = maybe_gene_ids_from_transcript_ids.str.upper().str.strip()
                num_gene_ids_in_transcripts = (
                    int(series.str.match(pattern).sum())
                    if pattern is not None
                    else int((series != "").sum())
                )

                gene_id_candidates[c.transcript_id] = {
                    "method": "derived",
                    "matches": num_gene_ids_in_transcripts,
                    "column": maybe_gene_ids_from_transcript_ids,
                }

            if gene_id_candidates:
                best_col_key = max(
                    gene_id_candidates, key=lambda k: gene_id_candidates[k]["matches"]
                )
                best = gene_id_candidates[best_col_key]
                method = best["method"]
                logger.info("%s was %s from %s in %s", c.gene_id, method, best_col_key, filename)
                df[c.gene_id] = best["column"]

        to_add = {
            c.pool: pool_dir,
        }

        df = df.assign(**to_add)

        for col in to_add:
            df[col] = df[col].astype(c.COLUMNS[col].dtype)

        if df.empty:
            logger.warning("vcf file empty: %s", filename)
        elif self._filter is not None:
            filtered = self._filter.apply(df)
            assert filtered is not None
            df = filtered
            if df.empty:
                logger.warning("config filter removes all incoming rows: %s", filename)

        if self._select:
            extra_multi = (
                [c.multi_isoform_impacts]
                if c.multi_isoform_impacts not in self._select
                else []
            )
            df = df[[*self._select, *extra_multi, *to_add.keys(), c.sample]].copy()

        for col in df.columns:
            if isinstance(df[col].dtype, pd.CategoricalDtype):
                df[col] = df[col].cat.remove_unused_categories()

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        logger.info("vcf import of %s took %.1f ms", filename, elapsed_ms)

        return df
