"""Streaming AWK-style reference implementation comparing multi-pool VCFs without GVI.

Demonstrates how Gene Variant Identifier's core classification rules (Background,
Candidate: Positional within pool, Candidate: Gene across all pools) map onto a
plain tabular/streaming pipeline on `tests/fixtures/vcf_pools/`.
"""

from __future__ import annotations

import os
import re
from collections import defaultdict
from pathlib import Path

from pysam import VariantFile

_INFO_LIST_RE = re.compile(r"^.*: '(.+)'\s*$")
_INFO_SEP_RE = re.compile(r"[|(]")


def classify_vcf_pools_streaming(pool_root: str | Path) -> dict[str, set[tuple[str, int, str]]]:
    """Classify multi-pool SnpEff VCFs using plain Python collections (equivalent to bcftools + awk).

    Returns sets of `(chrom, pos, gene_id)` for:
      - `background`: variants at `(chrom, pos)` shared by >1 pool
      - `candidate_positional`: non-background variants at `(pool, chrom, pos)` shared by >1 sample
      - `candidate_gene`: non-background variants in a `gene_id` shared by >1 sample across all pools
    """
    root = Path(pool_root)
    records: list[tuple[str, str, str, int, str]] = []  # (pool, sample, chrom, pos, gene_id)

    for pool_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        for vcf_path in sorted(pool_dir.glob("*.vcf*")):
            with VariantFile(str(vcf_path)) as vf:
                type_key = "TYPE" if "TYPE" in vf.header.info else "VARTYPE"
                eff_key = "EFF" if "EFF" in vf.header.info else "ANN"
                desc = vf.header.info[eff_key].description or ""
                match = _INFO_LIST_RE.match(desc)
                assert match is not None
                fields = [s.strip(" ][)") for s in _INFO_SEP_RE.split(match[1])]

                for rec in vf:
                    if not rec.alts:
                        continue
                    chrom = rec.chrom if rec.chrom.startswith("chr") else f"chr{rec.chrom}"
                    types = rec.info.get(type_key) or ()
                    eff_raw = rec.info.get(eff_key) or ()
                    eff_vals = (
                        [s.strip(" )") for s in _INFO_SEP_RE.split(eff_raw[0])] if eff_raw else []
                    )
                    eff_map = dict(zip(fields, eff_vals, strict=False))

                    effect = eff_map.get("Effect", "")
                    if effect == "SYNONYMOUS_CODING":
                        continue

                    gene_id = (
                        eff_map.get("Gene_ID") or eff_map.get("Transcript_ID", "").split(".")[0]
                    )
                    for idx, _alt in enumerate(rec.alts):
                        vtype = str(types[idx] if idx < len(types) else types[-1]).upper()
                        if vtype != "SNP":
                            continue
                        for sample in rec.samples:
                            records.append(
                                (pool_dir.name, str(sample), chrom, int(rec.pos), gene_id)
                            )

    pools_by_pos: dict[tuple[str, int], set[str]] = defaultdict(set)
    samples_by_pool_pos: dict[tuple[str, str, int], set[str]] = defaultdict(set)
    samples_by_gene: dict[str, set[str]] = defaultdict(set)

    for pool, sample, chrom, pos, gene_id in records:
        pools_by_pos[(chrom, pos)].add(pool)
        samples_by_pool_pos[(pool, chrom, pos)].add(sample)
        samples_by_gene[gene_id].add(sample)

    background: set[tuple[str, int, str]] = set()
    cand_pos: set[tuple[str, int, str]] = set()
    cand_gene: set[tuple[str, int, str]] = set()

    for pool, _sample, chrom, pos, gene_id in records:
        is_bg = len(pools_by_pos[(chrom, pos)]) > 1
        key = (chrom, pos, gene_id)
        if is_bg:
            background.add(key)
        else:
            if len(samples_by_pool_pos[(pool, chrom, pos)]) > 1:
                cand_pos.add(key)
            if len(samples_by_gene[gene_id]) > 1:
                cand_gene.add(key)

    return {
        "background": background,
        "candidate_positional": cand_pos,
        "candidate_gene": cand_gene,
    }


if __name__ == "__main__":
    default_root = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "tests",
        "fixtures",
        "vcf_pools",
    )
    results = classify_vcf_pools_streaming(default_root)
    for bucket, items in results.items():
        print(f"{bucket}: {sorted(items)}")
