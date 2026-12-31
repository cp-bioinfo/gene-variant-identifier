"""Deterministic serializers for DataFrames and XLSX workbooks.

Kept compatible with both the legacy Python 3.6 / pandas 0.23 / openpyxl 2.5
oracle environment and modern Python 3.12+ / pandas 2.3–3.0 / openpyxl 3.x.
"""

import math
import openpyxl


def normalize_scalar(val):
    if val is None:
        return None
    if isinstance(val, bool):
        return val
    # numpy scalar handling without importing numpy directly
    if hasattr(val, "item") and callable(val.item):
        val = val.item()
    if isinstance(val, bool):
        return val
    if isinstance(val, int):
        return int(val)
    if isinstance(val, float):
        if math.isnan(val):
            return None
        return round(float(val), 10)
    return str(val)


def snapshot_dataframe(df):
    columns = [str(col) for col in df.columns]
    rows = [
        [normalize_scalar(cell) for cell in row]
        for row in df.itertuples(index=False, name=None)
    ]
    return {
        "columns": columns,
        "rows": rows,
    }


def _extract_conditional_formatting(ws):
    entries = []
    for cf in ws.conditional_formatting:
        sqref = str(cf.sqref) if hasattr(cf, "sqref") else str(cf)
        rules = cf.rules if hasattr(cf, "rules") else cf.cfRule
        for rule in rules:
            bg_color = None
            if rule.dxf and rule.dxf.fill and rule.dxf.fill.bgColor:
                bg_color = rule.dxf.fill.bgColor.rgb
            entries.append(
                {
                    "sqref": sqref,
                    "type": rule.type,
                    "formula": [str(f) for f in rule.formula],
                    "bg_color": str(bg_color) if bg_color is not None else None,
                }
            )
    entries.sort(key=lambda item: (item["sqref"], item["formula"], item["bg_color"] or ""))
    return entries


def snapshot_workbook(xlsx_path):
    wb = openpyxl.load_workbook(xlsx_path, data_only=False)
    sheets = []
    for name in wb.sheetnames:
        ws = wb[name]
        rows = [
            [normalize_scalar(cell.value) for cell in row]
            for row in ws.iter_rows()
        ]
        col_formats = {
            col_key: dim.number_format
            for col_key, dim in sorted(ws.column_dimensions.items())
            if dim.number_format and dim.number_format != "General"
        }
        sheets.append(
            {
                "name": name,
                "rows": rows,
                "freeze_panes": ws.freeze_panes,
                "autofilter_ref": ws.auto_filter.ref if ws.auto_filter else None,
                "column_formats": col_formats,
                "conditional_formatting": _extract_conditional_formatting(ws),
            }
        )
    wb.close()
    return {
        "sheet_names": list(wb.sheetnames),
        "sheets": sheets,
    }
