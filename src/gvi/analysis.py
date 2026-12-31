"""Pure DataFrame analysis functions decoupled from filesystem I/O."""

from __future__ import annotations

import logging
import time

import pandas as pd
from natsort import natsorted

from gvi import columns as c
from gvi import utils

logger = logging.getLogger(__name__)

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
    """Count distinct pools minus one sharing each `(chromo, pos)`."""
    return add_hit_column(df, c.background, [c.chromo, c.pos], c.pool)


def add_candidate_pos_mutations(df: pd.DataFrame) -> pd.DataFrame:
    """Count distinct samples minus one sharing `(pool, chromo, pos)` within each pool."""
    return add_hit_column(df, c.cand_pos, [c.pool, c.chromo, c.pos], c.sample)


def add_candidate_gene_mutations(df: pd.DataFrame) -> pd.DataFrame:
    """Count distinct samples minus one sharing `gene_id` across all pools."""
    return add_hit_column(df, c.cand_gene, [c.gene_id], c.sample)


def add_candidate_gene_hh_ratios(df: pd.DataFrame, hom_value: str = c.hom) -> pd.DataFrame:
    """Compute per-gene fraction of variant rows equal to `hom_value`."""
    if df.empty:
        return df

    observed_values = set(df[c.hh].dropna().astype(str).unique())
    if hom_value not in observed_values:
        logger.warning("%s not found in %s values: %s", hom_value, c.hh, sorted(observed_values))
        return df

    is_hom = (df[c.hh].astype(str) == hom_value).astype(float)
    df_hh = is_hom.groupby(df[c.gene_id]).mean().to_frame(name=c.cand_gene_hom_ratio)
    return df.merge(df_hh, left_on=[c.gene_id], right_index=True, how="inner")


def merge_flagged_genes(df: pd.DataFrame, flagged_genes: pd.DataFrame | None) -> pd.DataFrame:
    """Left-join flagged-gene indicator columns onto `df` with boolean False fill."""
    if flagged_genes is None or not len(flagged_genes):
        return df
    merged = df.merge(flagged_genes, left_on=c.gene_id, right_index=True, how="left")
    for col in flagged_genes.columns:
        merged[col] = merged[col].astype("boolean").fillna(False).astype(bool)
    return merged


def pivot_pool(idx: list[str], pool: str, df: pd.DataFrame) -> pd.DataFrame:
    """Pivot a single pool's variants with samples as columns counting hits."""
    t0 = time.perf_counter()

    def agg(x: pd.Series) -> int:
        return len(x)

    df1 = df.pivot_table(
        index=idx,
        columns=[c.sample],
        aggfunc=agg,
        fill_value=0,
        observed=True,
    )

    if isinstance(df1.columns, pd.MultiIndex) and df1.columns.nlevels == 2:
        df1.columns = df1.columns.get_level_values(-1)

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
