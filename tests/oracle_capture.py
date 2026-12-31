"""Capture golden baseline snapshots from the unmodified legacy Python 3.6 oracle.

Usage:
    ./venv/bin/python tests/oracle_capture.py
"""

import json
import os
import platform
import shutil
import sys
import tempfile

import numpy
import openpyxl
import pandas
import pysam
import yaml

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC_DIR = os.path.join(REPO_ROOT, "src")
for _p in (SRC_DIR, REPO_ROOT):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from gvi import GeneVariantIdentifier  # noqa: E402
from tests.workbook_snapshot import snapshot_dataframe, snapshot_workbook  # noqa: E402

FIXTURES_DIR = os.path.join(REPO_ROOT, "tests", "fixtures")
GOLDEN_DIR = os.path.join(REPO_ROOT, "tests", "golden")


def run_scenario(fixture_name, config_overrides=None):
    with tempfile.TemporaryDirectory() as tmp:
        pool_root = os.path.join(tmp, fixture_name)
        shutil.copytree(os.path.join(FIXTURES_DIR, fixture_name), pool_root)

        if config_overrides:
            cfg_path = os.path.join(pool_root, "gene_variant_identifier.yaml")
            with open(cfg_path, encoding="utf-8") as fh:
                cfg = yaml.safe_load(fh)
            cfg.update(config_overrides)
            with open(cfg_path, "w", encoding="utf-8") as fh:
                yaml.safe_dump(cfg, fh, default_flow_style=False)

        gvi = GeneVariantIdentifier(pool_root)
        loaded_df = gvi.load_dataframes()
        # Sort loaded_df deterministically for snapshot comparison because
        # load_dataframes iterates over filesystem glob + ThreadPoolExecutor completion order.
        sort_cols = [
            col
            for col in ["pool", "sample", "chromo", "pos", "ref", "change"]
            if col in loaded_df.columns
        ]
        loaded_sorted = loaded_df.sort_values(by=sort_cols).reset_index(drop=True)

        pivots = gvi.analyse(loaded_df)
        outfile = gvi.exporter.export(pivots)

        return {
            "oracle_environment": {
                "python": platform.python_version(),
                "pandas": pandas.__version__,
                "numpy": numpy.__version__,
                "pysam": pysam.__version__,
                "openpyxl": openpyxl.__version__,
            },
            "fixture": fixture_name,
            "config_overrides": config_overrides or {},
            "pool_dirs": list(gvi.pool_dirs),
            "loaded": snapshot_dataframe(loaded_sorted),
            "pivot_order": list(pivots.keys()),
            "pivots": {name: snapshot_dataframe(df) for name, df in pivots.items()},
            "workbook": snapshot_workbook(outfile),
        }


def main():
    os.makedirs(GOLDEN_DIR, exist_ok=True)
    scenarios = [
        ("snpeff_pools_details_true", "snpeff_pools", None),
        ("snpeff_pools_details_false", "snpeff_pools", {"Flagged Genes Details": False}),
        ("vcf_pools", "vcf_pools", None),
    ]

    for output_name, fixture_name, overrides in scenarios:
        first = run_scenario(fixture_name, overrides)
        second = run_scenario(fixture_name, overrides)
        if first != second:
            raise RuntimeError("Non-deterministic oracle output for scenario: " + output_name)
        out_path = os.path.join(GOLDEN_DIR, output_name + ".json")
        with open(out_path, "w", encoding="utf-8") as fh:
            json.dump(first, fh, indent=2, sort_keys=True)
            fh.write("\n")
        print("Captured deterministic golden baseline:", out_path)


if __name__ == "__main__":
    main()
