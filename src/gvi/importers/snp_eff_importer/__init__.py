import logging
import os
import re
import time

import pandas as pd

from gvi import columns as c

logger = logging.getLogger(__name__)

EXTENSION = "snpeff"

EXTENSION_RE = re.compile(r"^(.*)\." + EXTENSION + r"$", re.I)

COMMENT_START = "# "
HEADER_START = COMMENT_START + c.COLUMNS[c.chromo].title
HEADER_SEP = "\t"


class SnpEffImporter:
    def __init__(self, data_filter=None, select=None):
        self._filter = data_filter
        self._select = select

    @classmethod
    def can_load(cls, filename):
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

    def import_as_dataframe(self, pool_dir, filename):
        t0 = time.perf_counter()
        sample_name = self.extract_sample_name(filename)

        try:
            df = self.read_snp_txt(filename)
        except StopIteration:
            logger.warning("cannot find header in SnpEff TXT file, skipping: %s", filename)
            return None

        to_add = {
            c.pool: pool_dir,
            c.sample: sample_name,
        }

        df = df.assign(**to_add)

        for col in to_add:
            df[col] = df[col].astype(c.COLUMNS[col].dtype)

        if self._filter is not None:
            df = self._filter.apply(df)

        if self._select:
            df = df[[*self._select, *to_add.keys()]].copy()

        for col in df.columns:
            if isinstance(df[col].dtype, pd.CategoricalDtype):
                df[col] = df[col].cat.remove_unused_categories()

        df = df.reset_index(drop=True)

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        logger.info("snpeff import of %s took %.1f ms", filename, elapsed_ms)
        return df

    def read_snp_txt(self, filename):
        columns, use_columns, dtypes = self.extract_columns(filename)

        kwargs = {
            "comment": "#",
            "header": None,
            "names": columns,
            "dtype": dtypes,
            "usecols": use_columns,
            "sep": "\t",
            "keep_default_na": False,
        }

        return pd.read_csv(filename, **kwargs)

    @staticmethod
    def extract_columns(filename):
        def _get_columns_line(s):
            return s.startswith(HEADER_START)

        with open(filename) as file:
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
    def extract_sample_name(filename):
        return os.path.splitext(os.path.basename(filename))[0]
