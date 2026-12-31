import functools
import glob
import logging
import os
import re

import pandas as pd

from gvi import columns as c

logger = logging.getLogger(__name__)

GENE_ID_REGEX = c.DEFAULT_GENE_ID_REGEX


class FlaggedGenesImporter:
    def __init__(
        self,
        path=None,
        filename=None,
        details=False,
        gene_id_pattern: str | re.Pattern[str] | None = GENE_ID_REGEX,
    ):
        self.absolute_path = None
        if isinstance(gene_id_pattern, str):
            self.gene_id_regex = re.compile(gene_id_pattern) if gene_id_pattern else None
        else:
            self.gene_id_regex = gene_id_pattern

        if filename is None:
            return

        if path is None:
            path = []
        elif not isinstance(path, list) and not isinstance(path, tuple):
            path = [path]

        relative_path = os.path.join(*path, filename)

        matching_files = glob.glob(os.path.abspath(relative_path))

        if matching_files:
            self.absolute_path = matching_files[0]
        else:
            logger.warning("unable to locate specified flagged genes file: %s", relative_path)

        self.details = details

    def load(self):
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
