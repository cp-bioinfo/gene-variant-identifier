from __future__ import annotations

import logging
import os
import re
import time
from collections.abc import Sequence

import pandas as pd

from gvi import columns as c
from gvi.filters import BooleanFilterTree

logger = logging.getLogger(__name__)

EXTENSION = "snpeff"
EXTENSION_RE = re.compile(r"^(.*)\." + EXTENSION + r"$", re.I)

COMMENT_START = "# "
HEADER_START = COMMENT_START + c.COLUMNS[c.chromo].title
HEADER_SEP = "\t"


class SnpEffImporter:
    def __init__(
        self,
        data_filter: BooleanFilterTree | None = None,
        select: Sequence[str] | None = None,
    ) -> None:
        self._filter = data_filter
        self._select = list(select) if select is not None else None

    @classmethod
    def can_load(cls, filename: str) -> bool:
        try:
            normalized_columns, *_ = cls.extract_columns(filename)
            if not normalized_columns:
                logger.warning(
                    "file-type appears to be SnpEff TXT, but none of the expected columns were found."
                )
                return False
            return True
        except UnicodeDecodeError:
            return False
        except StopIteration:
            return False

    def import_as_dataframe(self, pool_dir: str, filename: str) -> pd.DataFrame | None:
        t0 = time.perf_counter()
        sample_name = self.extract_sample_name(filename)

        try:
            df = self.read_snp_txt(filename)
        except StopIteration:
            logger.warning("cannot find header in SnpEff TXT file, skipping: %s", filename)
            return None

        multi_flags = self._compute_multi_isoform_flags(df)

        to_add = {
            c.multi_isoform_impacts: multi_flags,
            c.pool: pool_dir,
            c.sample: sample_name,
        }

        df = df.assign(**to_add)

        for col in to_add:
            df[col] = df[col].astype(c.COLUMNS[col].dtype)

        if self._filter is not None:
            filtered = self._filter.apply(df)
            assert filtered is not None
            df = filtered

        if self._select:
            extra_multi = (
                [c.multi_isoform_impacts]
                if c.multi_isoform_impacts not in self._select
                else []
            )
            df = df[[*self._select, *extra_multi, c.pool, c.sample]].copy()

        for col in df.columns:
            if isinstance(df[col].dtype, pd.CategoricalDtype):
                df[col] = df[col].cat.remove_unused_categories()

        df = df.reset_index(drop=True)

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        logger.info("snpeff import of %s took %.1f ms", filename, elapsed_ms)
        return df

    @staticmethod
    def _compute_multi_isoform_flags(df: pd.DataFrame) -> pd.Series:
        """Return 'Y' when a variant allele has >1 distinct (effect_impact, effect) in the file."""
        if df.empty:
            return pd.Series([], index=df.index, dtype=c.OBJECT)
        key_cols = [col for col in (c.chromo, c.pos, c.ref, c.change) if col in df.columns]
        if not key_cols or (c.effect not in df.columns and c.effect_impact not in df.columns):
            return pd.Series(["N"] * len(df), index=df.index, dtype=c.OBJECT)

        imp_s = (
            df[c.effect_impact].astype(str).str.strip().str.upper()
            if c.effect_impact in df.columns
            else pd.Series([""] * len(df), index=df.index)
        )
        eff_s = (
            df[c.effect].astype(str).str.strip().str.upper()
            if c.effect in df.columns
            else pd.Series([""] * len(df), index=df.index)
        )
        sig_col = "_gvi_isoform_sig"
        sig_vals = imp_s + "\x1f" + eff_s
        work = df[key_cols].assign(**{sig_col: sig_vals.where((imp_s != "") | (eff_s != ""), pd.NA)})
        distinct_counts = work.groupby(key_cols, observed=True, dropna=False)[sig_col].transform(
            "nunique"
        )
        return distinct_counts.gt(1).map({True: "Y", False: "N"}).astype(c.OBJECT)

    def read_snp_txt(self, filename: str) -> pd.DataFrame:
        columns, use_columns, dtypes = self.extract_columns(filename)
        return pd.read_csv(
            filename,
            comment="#",
            header=None,
            names=columns,
            dtype=dtypes,
            usecols=use_columns,
            sep="\t",
            keep_default_na=False,
        )

    @staticmethod
    def extract_columns(filename: str) -> tuple[list[str | None], list[str], dict[str, str]]:
        def _get_columns_line(s: str) -> bool:
            return s.startswith(HEADER_START)

        with open(filename, encoding="utf-8") as file:
            try:
                raw_column_str = next(filter(_get_columns_line, file))
            except StopIteration:
                raise StopIteration("Unable to parse snpEff header") from None

            raw_columns = raw_column_str[len(COMMENT_START) :].strip().split(HEADER_SEP)
            normalized_columns = c.normalize(raw_columns)
            use_columns = [col for col in normalized_columns if col is not None]
            dtypes = {col: c.COLUMNS[col].dtype for col in use_columns}
            return normalized_columns, use_columns, dtypes

    @staticmethod
    def extract_sample_name(filename: str) -> str:
        return os.path.splitext(os.path.basename(filename))[0]
