"""Tests for GVI-020 decoupled GUI controller and optional PySide6 launcher."""

from __future__ import annotations

import builtins
import os
import shutil
import tempfile
import threading
import unittest
from unittest.mock import patch

from gvi.gui import (
    GuiRunRequest,
    RunCancelledError,
    load_initial_config,
    main,
    run_analysis,
    validate_filters_yaml,
)
from tests.oracle_capture import FIXTURES_DIR


class TestGuiControllerAndLauncher(unittest.TestCase):
    def test_validate_filters_yaml_feedback(self):
        ok_empty, msg_empty = validate_filters_yaml("")
        self.assertTrue(ok_empty)
        self.assertIn("No filters", msg_empty)

        ok_list, msg_list = validate_filters_yaml(
            "- name: min_qual\n  include:\n    column: qual\n    ge: 30\n"
        )
        self.assertTrue(ok_list)
        self.assertIn("1 rule", msg_list)

        ok_bad_yaml, msg_bad_yaml = validate_filters_yaml("- name: [unclosed")
        self.assertFalse(ok_bad_yaml)
        self.assertIn("YAML syntax error", msg_bad_yaml)

        ok_bad_rule, msg_bad_rule = validate_filters_yaml(
            "- name: bad\n  include:\n    column: qual\n    unknown_op: 5\n"
        )
        self.assertFalse(ok_bad_rule)
        self.assertIn("bad", msg_bad_rule)

    def test_load_initial_config_reads_legacy_yaml(self):
        cfg = load_initial_config(os.path.join(FIXTURES_DIR, "snpeff_pools"))
        self.assertIn("Filters", cfg)
        self.assertIn("Select Columns", cfg)
        self.assertEqual(load_initial_config("/does/not/exist"), {})

    def test_run_analysis_reports_progress_and_sheet_summaries(self):
        with tempfile.TemporaryDirectory() as tmp:
            pool_root = os.path.join(tmp, "snpeff_pools")
            shutil.copytree(os.path.join(FIXTURES_DIR, "snpeff_pools"), pool_root)
            out_xlsx = os.path.join(tmp, "gui_out.xlsx")

            progress_events: list[tuple[int, str]] = []
            result = run_analysis(
                GuiRunRequest(pool_root=pool_root, output_path=out_xlsx),
                progress_cb=lambda pct, msg: progress_events.append((pct, msg)),
            )

            self.assertEqual(result.output_path, out_xlsx)
            self.assertTrue(os.path.isfile(out_xlsx))
            self.assertGreaterEqual(len(progress_events), 4)
            self.assertEqual(progress_events[-1][0], 100)
            sheet_names = [s.name for s in result.sheets]
            self.assertEqual(
                sheet_names,
                [
                    "pool_1",
                    "pool_2",
                    "pool_10",
                    "Background",
                    "Candidate Functional Sibling/Clone",
                    "Candidate Enriched Allele",
                    "Flagged Gene",
                ],
            )

    def test_run_analysis_vcf_export_and_cancellation(self):
        with tempfile.TemporaryDirectory() as tmp:
            pool_root = os.path.join(tmp, "vcf_pools")
            shutil.copytree(os.path.join(FIXTURES_DIR, "vcf_pools"), pool_root)
            out_vcf = os.path.join(tmp, "gui_out.vcf")

            result = run_analysis(
                GuiRunRequest(
                    pool_root=pool_root,
                    output_path=out_vcf,
                    export_format="vcf",
                )
            )
            self.assertEqual(result.vcf_sources, 2)
            self.assertTrue(os.path.isfile(out_vcf))

            # Pre-set cancel event stops cleanly before work executes
            cancel = threading.Event()
            cancel.set()
            with self.assertRaises(RunCancelledError):
                run_analysis(GuiRunRequest(pool_root=pool_root), cancel_event=cancel)

    def test_gui_main_prints_install_hint_when_pyside6_missing(self):
        real_import = builtins.__import__

        def _block_pyside(name, *args, **kwargs):
            if name == "PySide6" or name.startswith("PySide6."):
                raise ImportError("No module named 'PySide6'")
            return real_import(name, *args, **kwargs)

        with patch.object(builtins, "__import__", side_effect=_block_pyside):
            with self.assertRaises(SystemExit) as ctx:
                main([])
            self.assertEqual(ctx.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
