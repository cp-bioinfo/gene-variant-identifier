from __future__ import annotations

import datetime
import logging
import re
import time
from collections.abc import Mapping

import pandas as pd
import xlsxwriter
from xlsxwriter.utility import xl_col_to_name, xl_rowcol_to_cell

from gvi import columns as c

logger = logging.getLogger(__name__)

EXCEL_MAX_SHEET_NAME = 31
DEFAULT_COLUMN_WIDTH = 15

SHEET_NAME_OVERRIDES = {
    c.COLUMNS[c.cand_pos].title: "Cand. Functional Sibling_Clone",
}

SHEET_NAME_SUBS = {
    "[": "(",
    "]": ")",
    ":": " - ",
    "*": " ",
    "?": " ",
    "/": "_",
    "\\": "_",
}

COLORS = {
    "gray": "#808080",
    "green": "#A9E894",
    "yellow": "#FFFA91",
}

HIGHLIGHT_COLORS = {
    c.background: COLORS["gray"],
    c.cand_pos: COLORS["yellow"],
    c.cand_gene: COLORS["green"],
}


class XlsxExporter:
    def __init__(self, basename: str) -> None:
        self.basename = basename

    def export(self, dataframes: Mapping[str, pd.DataFrame]) -> str:
        if self.basename.lower().endswith(".xlsx"):
            outfile = self.basename
        else:
            now = datetime.datetime.now().strftime("%Y-%m-%d_%H%M%S")
            outfile = f"{self.basename}.{now}.xlsx"

        used_names: set[str] = set()
        with pd.ExcelWriter(
            outfile,
            engine="xlsxwriter",
            engine_kwargs={"options": {"strings_to_formulas": False, "strings_to_urls": False}},
        ) as writer:
            for pool_name, df in dataframes.items():
                t0 = time.perf_counter()
                sheet_name = self.unique_sheet_name(pool_name, used_names)
                used_names.add(sheet_name)
                self.process_pool(writer, df, sheet_name)
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                logger.info("%s export took %.1f ms", pool_name, elapsed_ms)

        return outfile

    @staticmethod
    def process_pool(
        writer: pd.ExcelWriter,
        df: pd.DataFrame,
        sheet_name: str,
    ) -> None:
        clean_name = XlsxExporter.clean_sheet_name(sheet_name)

        df.rename(index=str, columns=c.OUTPUT_NAMES).to_excel(
            writer, sheet_name=clean_name, index=False
        )

        af_row, af_col = df.shape
        workbook: xlsxwriter.Workbook = writer.book
        sheet = workbook.get_worksheet_by_name(clean_name)

        for idx, col in enumerate(df.columns):
            col_meta = c.COLUMNS.get(col)
            cell_format = (
                workbook.add_format(col_meta.xlsx_format)
                if col_meta is not None and col_meta.xlsx_format
                else None
            )
            sheet.set_column(idx, idx, DEFAULT_COLUMN_WIDTH, cell_format)

        for col, bg_color in HIGHLIGHT_COLORS.items():
            XlsxExporter.highlight(workbook, sheet, df, col, bg_color)

        sheet.freeze_panes(1, 0)

        if af_row > 0 and af_col > 0:
            sheet.autofilter(0, 0, af_row, af_col - 1)

    @staticmethod
    def clean_sheet_name(sheet_name: str) -> str:
        if sheet_name in SHEET_NAME_OVERRIDES:
            return SHEET_NAME_OVERRIDES[sheet_name]
        for _out, _in in SHEET_NAME_SUBS.items():
            sheet_name = sheet_name.replace(_out, _in)
        cleaned = re.sub(r"\s+", " ", sheet_name).strip()
        return cleaned[:EXCEL_MAX_SHEET_NAME].rstrip()

    @staticmethod
    def unique_sheet_name(sheet_name: str, used_names: set[str]) -> str:
        base = XlsxExporter.clean_sheet_name(sheet_name) or "Sheet"
        if base not in used_names:
            return base
        counter = 2
        while True:
            suffix = f"_{counter}"
            candidate = f"{base[: EXCEL_MAX_SHEET_NAME - len(suffix)].rstrip()}{suffix}"
            if candidate not in used_names:
                return candidate
            counter += 1

    @staticmethod
    def format_column(
        workbook: xlsxwriter.Workbook,
        sheet,
        df: pd.DataFrame,
        col: str,
        xlsx_format: dict[str, str],
    ) -> None:
        if col not in df.columns:
            return
        column = xl_col_to_name(df.columns.get_loc(col))
        _format = workbook.add_format(xlsx_format)
        sheet.set_column(f"{column}:{column}", DEFAULT_COLUMN_WIDTH, _format)

    @staticmethod
    def highlight(
        workbook: xlsxwriter.Workbook,
        sheet,
        df: pd.DataFrame,
        col: str,
        bg_color: str,
    ) -> None:
        af_row, af_col = df.shape
        if col not in df.columns or af_row == 0 or af_col == 0:
            return
        whole_sheet_end = xl_rowcol_to_cell(af_row, af_col - 1)
        column = df.columns.get_loc(col)
        ref = xl_rowcol_to_cell(1, column, col_abs=True)
        _format = workbook.add_format({"bg_color": bg_color})
        sheet.conditional_format(
            f"A2:{whole_sheet_end}",
            {
                "type": "formula",
                "criteria": f"={ref}>0",
                "format": _format,
                "stop_if_true": True,
            },
        )
