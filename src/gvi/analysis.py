"""Pure DataFrame analysis functions decoupled from filesystem I/O."""

from __future__ import annotations

import logging
import time
from typing import Any

import pandas as pd
from natsort import natsorted

from gvi import columns as c
from gvi import utils

logger = logging.getLogger(__name__)

_IUPAC_AMBIGUITY: dict[str, frozenset[str]] = {
    "R": frozenset({"A", "G"}),
    "Y": frozenset({"C", "T"}),
    "S": frozenset({"G", "C"}),
    "W": frozenset({"A", "T"}),
    "K": frozenset({"G", "T"}),
    "M": frozenset({"A", "C"}),
    "B": frozenset({"C", "G", "T"}),
    "D": frozenset({"A", "G", "T"}),
    "H": frozenset({"A", "C", "T"}),
    "V": frozenset({"A", "C", "G"}),
    "N": frozenset({"A", "C", "G", "T"}),
}
_CANON_REF_COL = "_gvi_canon_ref"
_CANON_ALT_COL = "_gvi_canon_alt"


def _canonical_alt_allele(ref: Any, change: Any) -> str:
    """Resolve IUPAC heterozygous SNV codes (e.g. G->R => A, C->Y => T) to implied alt allele(s)."""
    ref_s = "" if pd.isna(ref) else str(ref).strip().upper()
    chg_s = "" if pd.isna(change) else str(change).strip().upper()
    if len(ref_s) == 1 and len(chg_s) == 1 and chg_s in _IUPAC_AMBIGUITY:
        implied = _IUPAC_AMBIGUITY[chg_s] - {ref_s}
        if len(implied) == 1:
            return next(iter(implied))
        if implied:
            return "/".join(sorted(implied))
    return chg_s


def _canonical_alt_series(df: pd.DataFrame) -> pd.Series:
    return pd.Series(
        [
            _canonical_alt_allele(r, a)
            for r, a in zip(df[c.ref], df[c.change], strict=True)
        ],
        index=df.index,
        dtype="object",
    )


def _add_allele_hit_column(
    df: pd.DataFrame,
    title: str,
    prefix_keys: list[str],
    count_by: str,
) -> pd.DataFrame:
    if c.ref not in df.columns or c.change not in df.columns:
        return add_hit_column(df, title, prefix_keys, count_by)

    working = df.assign(
        **{
            _CANON_REF_COL: df[c.ref].astype("string").str.strip().str.upper().fillna(""),
            _CANON_ALT_COL: _canonical_alt_series(df),
        }
    )
    out = add_hit_column(working, title, [*prefix_keys, _CANON_REF_COL, _CANON_ALT_COL], count_by)
    return out.drop(columns=[_CANON_REF_COL, _CANON_ALT_COL])

# Deterministic cross-OS / cross-engine tie-break columns appended whenever present.
_SUMMARY_TIE_BREAKERS: tuple[str, ...] = (
    c.pool,
    c.sample,
    c.ref,
    c.change,
    c.gene_id,
    c.effect,
)
_PIVOT_TIE_BREAKERS: tuple[str, ...] = (
    c.ref,
    c.change,
    c.gene_id,
    c.effect,
)


def _deterministic_sort(
    df: pd.DataFrame,
    primary_by: list[str],
    primary_ascending: list[bool],
    tie_breakers: tuple[str, ...],
) -> pd.DataFrame:
    """Sort `df` with stable mergesort and deterministic tie-breakers across OSes."""
    extra = [col for col in tie_breakers if col in df.columns and col not in primary_by]
    return df.sort_values(
        by=[*primary_by, *extra],
        ascending=[*primary_ascending, *([True] * len(extra))],
        kind="mergesort",
    )


def add_hit_column(
    df: pd.DataFrame,
    title: str,
    intersect: list[str],
    count_by: str,
    agg: str = "nunique",
) -> pd.DataFrame:
    counts = (df.groupby(intersect, observed=True)[count_by].agg(agg) - 1).to_frame(name=title)
    return df.merge(counts, left_on=intersect, right_on=intersect, how="inner")


def add_background_mutations(df: pd.DataFrame) -> pd.DataFrame:
    """Count distinct pools minus one sharing each canonical `(chromo, pos, ref, alt)` allele."""
    return _add_allele_hit_column(df, c.background, [c.chromo, c.pos], c.pool)


def add_candidate_pos_mutations(df: pd.DataFrame) -> pd.DataFrame:
    """Count distinct samples minus one sharing canonical `(pool, chromo, pos, ref, alt)` within each pool."""
    return _add_allele_hit_column(df, c.cand_pos, [c.pool, c.chromo, c.pos], c.sample)


def add_candidate_gene_mutations(df: pd.DataFrame) -> pd.DataFrame:
    """Count distinct samples minus one sharing `gene_id` across non-background rows."""
    if c.background not in df.columns:
        return add_hit_column(df, c.cand_gene, [c.gene_id], c.sample)

    non_bg = df[df[c.background] == 0]
    counts = (
        (non_bg.groupby([c.gene_id], observed=True)[c.sample].agg("nunique") - 1)
        .clip(lower=0)
        .to_frame(name=c.cand_gene)
    )
    merged = df.merge(counts, left_on=[c.gene_id], right_index=True, how="left")
    merged[c.cand_gene] = merged[c.cand_gene].fillna(0).astype(c.INT64)
    merged.loc[merged[c.background] > 0, c.cand_gene] = 0
    return merged


def add_candidate_gene_hh_ratios(df: pd.DataFrame, hom_value: str = c.hom) -> pd.DataFrame:
    """Compute per-gene fraction of non-background variant rows equal to `hom_value`."""
    if df.empty:
        return df

    source = df[df[c.background] == 0] if c.background in df.columns else df
    if source.empty:
        logger.warning("no non-background rows available for %s calculation", c.cand_gene_hom_ratio)
        return df

    observed_values = set(source[c.hh].dropna().astype(str).unique())
    if hom_value not in observed_values:
        logger.warning("%s not found in %s values: %s", hom_value, c.hh, sorted(observed_values))
        return df

    is_hom = (source[c.hh].astype(str) == hom_value).astype(float)
    df_hh = is_hom.groupby(source[c.gene_id], observed=True).mean().to_frame(name=c.cand_gene_hom_ratio)
    return df.merge(df_hh, left_on=[c.gene_id], right_index=True, how="left")


def merge_flagged_genes(df: pd.DataFrame, flagged_genes: pd.DataFrame | None) -> pd.DataFrame:
    """Left-join flagged-gene indicator columns onto `df` with boolean False fill."""
    if flagged_genes is None or not len(flagged_genes):
        return df
    merged = df.merge(flagged_genes, left_on=c.gene_id, right_index=True, how="left")
    for col in flagged_genes.columns:
        merged[col] = merged[col].astype("boolean").fillna(False).astype(bool)
    return merged


def pivot_pool(idx: list[str], pool: str, df: pd.DataFrame) -> pd.DataFrame:
    """Pivot a single pool's variants with samples as columns counting hits (preserving NaN index rows)."""
    t0 = time.perf_counter()

    if df.empty:
        result = pd.DataFrame(columns=list(idx))
        logger.info("splitting %s took %.1f ms", pool, (time.perf_counter() - t0) * 1000.0)
        return result

    working = df.copy()
    if isinstance(working[c.sample].dtype, pd.CategoricalDtype):
        working[c.sample] = working[c.sample].cat.remove_unused_categories()

    df1 = (
        working.groupby([*idx, c.sample], observed=True, dropna=False)
        .size()
        .unstack(c.sample, fill_value=0)
    )
    df1.columns.name = None

    result = utils.reset_categorical_index(df1)
    result = _deterministic_sort(
        result,
        [c.chromo, c.pos, c.hh],
        [True, True, False],
        _PIVOT_TIE_BREAKERS,
    ).reset_index(drop=True)
    logger.info("splitting %s took %.1f ms", pool, (time.perf_counter() - t0) * 1000.0)
    return result


def analyse_variants(
    full_df: pd.DataFrame,
    *,
    flagged_genes: pd.DataFrame | None = None,
    include_flagged_summary: bool = False,
    hom_value: str = c.hom,
) -> dict[str, pd.DataFrame]:
    """Run full variant comparison purely in-memory, returning pool and summary tables."""
    t0 = time.perf_counter()
    enriched = merge_flagged_genes(full_df, flagged_genes)
    enriched = add_background_mutations(enriched)
    enriched = add_candidate_pos_mutations(enriched)
    enriched = add_candidate_gene_mutations(enriched)
    enriched = add_candidate_gene_hh_ratios(enriched, hom_value=hom_value)
    logger.info("mutation analysis took %.1f ms", (time.perf_counter() - t0) * 1000.0)

    t1 = time.perf_counter()
    dfg = enriched.groupby(c.pool, observed=True)
    idx = [col for col in enriched.columns if col not in {c.sample, c.pool}]

    dfs: dict[str, pd.DataFrame] = {}
    for pool in natsorted(dfg.groups.keys()):
        pool_df = dfg.get_group(pool)
        try:
            dfs[pool] = pivot_pool(idx, pool, pool_df)
        except Exception as exc:
            raise RuntimeError(f"{pool!r} generated an exception: {exc}") from exc
    logger.info("pool splitting took %.1f ms total", (time.perf_counter() - t1) * 1000.0)

    t2 = time.perf_counter()
    dfs[c.COLUMNS[c.background].title] = _deterministic_sort(
        enriched[enriched[c.background] > 0],
        [c.background, c.chromo, c.pos, c.hh],
        [False, True, True, False],
        _SUMMARY_TIE_BREAKERS,
    ).reset_index(drop=True)

    dfs[c.COLUMNS[c.cand_pos].title] = _deterministic_sort(
        enriched[(enriched[c.cand_pos] > 0) & (enriched[c.background] == 0)],
        [c.cand_pos, c.chromo, c.pos, c.hh],
        [False, True, True, False],
        _SUMMARY_TIE_BREAKERS,
    ).reset_index(drop=True)

    dfs[c.COLUMNS[c.cand_gene].title] = _deterministic_sort(
        enriched[(enriched[c.cand_gene] > 0) & (enriched[c.background] == 0)],
        [c.cand_gene, c.chromo, c.pos, c.hh],
        [False, True, True, False],
        _SUMMARY_TIE_BREAKERS,
    ).reset_index(drop=True)

    if include_flagged_summary and c.flagged_gene in enriched.columns:
        dfs[c.COLUMNS[c.flagged_gene].title] = _deterministic_sort(
            enriched[enriched[c.flagged_gene].astype(bool) & (enriched[c.background] == 0)],
            [c.chromo, c.pos, c.hh],
            [True, True, False],
            _SUMMARY_TIE_BREAKERS,
        ).reset_index(drop=True)

    logger.info("summary results took %.1f ms", (time.perf_counter() - t2) * 1000.0)
    return dfs
