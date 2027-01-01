"""End-to-end CLI tests for GVI-014 (modern flags + legacy YAML compatibility)."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from typer.testing import CliRunner

from gvi import __version__
from gvi.cli import app
from tests.oracle_capture import FIXTURES_DIR, REPO_ROOT
from tests.workbook_snapshot import snapshot_workbook


class TestCli(unittest.TestCase):
    def setUp(self) -> None:
        self.runner = CliRunner()

    def test_version_flag(self):
        result = self.runner.invoke(app, ["--version"])
        self.assertEqual(result.exit_code, 0)
        self.assertIn(__version__, result.stdout)

    def test_legacy_yaml_autodiscovery_mode(self):
        with tempfile.TemporaryDirectory() as tmp:
            pool_root = os.path.join(tmp, "snpeff_pools")
            shutil.copytree(os.path.join(FIXTURES_DIR, "snpeff_pools"), pool_root)
            result = self.runner.invoke(app, [pool_root, "--quiet"])
            self.assertEqual(result.exit_code, 0, msg=result.output)
            outfile = result.stdout.strip()
            self.assertTrue(os.path.isfile(outfile))
            snap = snapshot_workbook(outfile)
            self.assertEqual(
                snap["sheet_names"],
                [
                    "pool_1",
                    "pool_2",
                    "pool_10",
                    "Background",
                    "Cand. Functional Sibling_Clone",
                    "Candidate Enriched Allele",
                    "Flagged Gene",
                ],
            )

    def test_filter_only_yaml_and_cli_flags(self):
        with tempfile.TemporaryDirectory() as tmp:
            pool_root = os.path.join(tmp, "snpeff_pools")
            shutil.copytree(os.path.join(FIXTURES_DIR, "snpeff_pools"), pool_root)
            # Remove legacy config to verify filter-only YAML + CLI flags work standalone
            os.remove(os.path.join(pool_root, "gene_variant_identifier.yaml"))

            filters_yaml = os.path.join(tmp, "filters_only.yaml")
            with open(filters_yaml, "w", encoding="utf-8") as fh:
                fh.write(
                    "- name: Min Quality\n"
                    "  include:\n"
                    "    column: qual\n"
                    "    ge: 30.0\n"
                    "- name: Exclude Synonymous\n"
                    "  exclude:\n"
                    "    column: effect\n"
                    "    eq: SYNONYMOUS_CODING\n"
                )

            cols_file = os.path.join(tmp, "cols.txt")
            with open(cols_file, "w", encoding="utf-8") as fh:
                fh.write("# Selected columns\nchromo\npos\nhh\ngene_id\neffect\n")

            out_xlsx = os.path.join(tmp, "custom_report.xlsx")
            flagged_xlsx = os.path.join(pool_root, "flagged_genes.xlsx")

            result = self.runner.invoke(
                app,
                [
                    pool_root,
                    "--filters",
                    filters_yaml,
                    "--columns-file",
                    cols_file,
                    "--flagged-genes",
                    flagged_xlsx,
                    "--no-flagged-gene-details",
                    "--output",
                    out_xlsx,
                    "--quiet",
                ],
            )
            self.assertEqual(result.exit_code, 0, msg=result.output)
            self.assertEqual(result.stdout.strip(), out_xlsx)
            self.assertTrue(os.path.isfile(out_xlsx))
            snap = snapshot_workbook(out_xlsx)
            # Verify --no-flagged-gene-details omitted Pathway_A / Pathway_B columns
            flagged_sheet = next(s for s in snap["sheets"] if s["name"] == "Flagged Gene")
            header = flagged_sheet["rows"][0]
            self.assertIn("Flagged Gene", header)
            self.assertNotIn("Pathway_A", header)

    def test_cli_flags_override_legacy_yaml(self):
        with tempfile.TemporaryDirectory() as tmp:
            pool_root = os.path.join(tmp, "snpeff_pools")
            shutil.copytree(os.path.join(FIXTURES_DIR, "snpeff_pools"), pool_root)
            out_xlsx = os.path.join(tmp, "override.xlsx")
            result = self.runner.invoke(
                app,
                [
                    pool_root,
                    "--columns",
                    "chromo,pos,hh",
                    "--columns",
                    "gene_id",
                    "--no-flagged-gene-details",
                    "--output",
                    out_xlsx,
                    "--quiet",
                ],
            )
            self.assertEqual(result.exit_code, 0, msg=result.output)
            snap = snapshot_workbook(out_xlsx)
            pool1_hdr = snap["sheets"][0]["rows"][0]
            self.assertEqual(pool1_hdr[:4], ["Chromo", "Position", "Homozygous", "Gene_ID"])
            self.assertNotIn("Pathway_A", pool1_hdr)

    def test_cli_error_exit_codes(self):
        with tempfile.TemporaryDirectory() as tmp:
            # Missing directory
            res_missing = self.runner.invoke(app, [os.path.join(tmp, "nope"), "--quiet"])
            self.assertEqual(res_missing.exit_code, 1)

            pool_root = os.path.join(tmp, "snpeff_pools")
            shutil.copytree(os.path.join(FIXTURES_DIR, "snpeff_pools"), pool_root)

            # Conflicting --columns and --columns-file
            cols_file = os.path.join(tmp, "cols.txt")
            Path(cols_file).write_text("chromo\n", encoding="utf-8")
            res_conflict = self.runner.invoke(
                app, [pool_root, "--columns", "chromo", "--columns-file", cols_file]
            )
            self.assertNotEqual(res_conflict.exit_code, 0)

            # Unknown column key
            res_bad_col = self.runner.invoke(
                app, [pool_root, "--columns", "not_a_column", "--quiet"]
            )
            self.assertEqual(res_bad_col.exit_code, 1)

            # Unknown exporter format
            res_bad_fmt = self.runner.invoke(app, [pool_root, "--format", "parquet", "--quiet"])
            self.assertEqual(res_bad_fmt.exit_code, 1)

    def test_legacy_root_script_invocation_works(self):
        with tempfile.TemporaryDirectory() as tmp:
            pool_root = os.path.join(tmp, "vcf_pools")
            shutil.copytree(os.path.join(FIXTURES_DIR, "vcf_pools"), pool_root)
            out_xlsx = os.path.join(tmp, "legacy_script.xlsx")
            script = os.path.join(REPO_ROOT, "gene_variant_identifier.py")
            proc = subprocess.run(
                [sys.executable, script, pool_root, "--output", out_xlsx, "--quiet"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            self.assertEqual(proc.stdout.strip(), out_xlsx)
            self.assertTrue(os.path.isfile(out_xlsx))


if __name__ == "__main__":
    unittest.main()
