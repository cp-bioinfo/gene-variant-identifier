from __future__ import annotations

import functools
import glob
import logging
import os
import re
from collections.abc import Sequence

import pandas as pd

from gvi import columns as c

logger = logging.getLogger(__name__)

GENE_ID_REGEX = c.DEFAULT_GENE_ID_REGEX


class FlaggedGenesImporter:
    def __init__(
        self,
        path: str | Sequence[str] | None = None,
        filename: str | None = None,
        details: bool = False,
        gene_id_pattern: str | re.Pattern[str] | None = GENE_ID_REGEX,
    ) -> None:
        self.absolute_path: str | None = None
        if isinstance(gene_id_pattern, str):
            self.gene_id_regex: re.Pattern[str] | None = (
                re.compile(gene_id_pattern) if gene_id_pattern else None
            )
        else:
            self.gene_id_regex = gene_id_pattern

        self.details = details
        if filename is None:
            return

        if path is None:
            parts: list[str] = []
        elif isinstance(path, str):
            parts = [path]
        else:
            parts = list(path)

        relative_path = os.path.join(*parts, filename)
        matching_files = glob.glob(os.path.abspath(relative_path))

        if matching_files:
            self.absolute_path = matching_files[0]
        else:
            logger.warning("unable to locate specified flagged genes file: %s", relative_path)

    def load(self) -> pd.DataFrame | None:
        if not self.absolute_path:
            return None

        ext = os.path.splitext(self.absolute_path)[1].lower()
        engine = "xlrd" if ext == ".xls" else "openpyxl"

        sheets = pd.read_excel(
            self.absolute_path,
            sheet_name=None,
            usecols=[0],
            engine=engine,
        )
        flagged_genes = {
            sheet_name: frame.iloc[:, 0].astype(str).str.upper().str.strip()
            for sheet_name, frame in sheets.items()
        }

        flagged_frames = []
        for sheet_name, sheet in flagged_genes.items():
            matched = (
                sheet[sheet.str.match(self.gene_id_regex)]
                if self.gene_id_regex is not None
                else sheet[(sheet != "") & (sheet != "NAN")]
            )
            flagged_frames.append(
                matched.drop_duplicates()
                .sort_values()
                .to_frame(name=c.gene_id)
                .assign(**{sheet_name: True})
                .set_index(c.gene_id)
            )

        if not flagged_frames:
            return pd.DataFrame(columns=[c.flagged_gene])

        combined = functools.reduce(lambda a, b: a.join(b, how="outer"), flagged_frames)
        for col in combined.columns:
            combined[col] = combined[col].astype("boolean").fillna(False).astype(bool)

        combined = combined.assign(**{c.flagged_gene: True})

        cols = combined.columns.tolist()
        cols = cols[-1:] + cols[:-1] if self.details else cols[-1:]

        return combined[cols]
