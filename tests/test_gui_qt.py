"""Optional offscreen PySide6 widget tests (exercised when the `gui` extra is installed)."""

from __future__ import annotations

import os
import shutil
import tempfile

import pytest

pytestmark = pytest.mark.gui


@pytest.fixture(scope="module")
def qapp():
    pytest.importorskip("PySide6", reason="optional gui extra (PySide6) not installed")
    from PySide6.QtWidgets import QApplication

    os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
    app = QApplication.instance() or QApplication([])
    yield app


def test_main_window_widgets_and_live_yaml_validation(qapp):
    from gvi.gui.app import GviMainWindow

    window = GviMainWindow()
    try:
        assert window.pool_edit.objectName() == "poolRootEdit"
        assert window.filter_editor.objectName() == "filterYamlEditor"
        assert window.run_btn.isEnabled()
        assert not window.cancel_btn.isEnabled()

        window.filter_editor.setPlainText(
            "- name: min_qual\n  include:\n    column: qual\n    ge: 30\n"
        )
        assert "1 rule" in window.validation_label.text()

        window.filter_editor.setPlainText(
            "- name: bad\n  include:\n    column: qual\n    nope: 1\n"
        )
        assert "bad" in window.validation_label.text()
    finally:
        window.close()


def test_main_window_runs_pipeline_and_populates_summary_table(qapp):
    from gvi.gui.app import GviMainWindow
    from tests.oracle_capture import FIXTURES_DIR

    window = GviMainWindow()
    try:
        with tempfile.TemporaryDirectory() as tmp:
            pool_root = os.path.join(tmp, "vcf_pools")
            shutil.copytree(os.path.join(FIXTURES_DIR, "vcf_pools"), pool_root)
            out_xlsx = os.path.join(tmp, "qt_test_out.xlsx")

            window.pool_edit.setText(pool_root)
            window.output_edit.setText(out_xlsx)
            window.run_btn.click()

            assert window._worker is not None
            assert window._worker.wait(15000), "GUI worker did not finish within 15s"
            qapp.processEvents()

            assert os.path.isfile(out_xlsx)
            assert window.open_btn.isEnabled()
            assert window.summary_table.rowCount() == 5
            item = window.summary_table.item(0, 0)
            assert item is not None and item.text() == "pool_1"
    finally:
        window.close()
