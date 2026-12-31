"""PySide6 desktop GUI for Gene Variant Identifier (optional `gui` extra)."""

from __future__ import annotations

import sys
import threading

import yaml
from PySide6.QtCore import QThread, QUrl, Signal
from PySide6.QtGui import QDesktopServices
from PySide6.QtWidgets import (
    QApplication,
    QCheckBox,
    QComboBox,
    QFileDialog,
    QFormLayout,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QMainWindow,
    QMessageBox,
    QPlainTextEdit,
    QProgressBar,
    QPushButton,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from gvi import __version__, registry
from gvi.gui.controller import (
    GuiRunRequest,
    GuiRunResult,
    RunCancelledError,
    load_initial_config,
    run_analysis,
    validate_filters_yaml,
)


class _AnalysisWorker(QThread):
    progress = Signal(int, str)
    succeeded = Signal(object)
    failed = Signal(str)
    cancelled = Signal()

    def __init__(self, request: GuiRunRequest) -> None:
        super().__init__()
        self._request = request
        self._cancel_event = threading.Event()

    def cancel(self) -> None:
        self._cancel_event.set()

    def run(self) -> None:
        try:
            result = run_analysis(
                self._request,
                progress_cb=lambda pct, msg: self.progress.emit(pct, msg),
                cancel_event=self._cancel_event,
            )
        except RunCancelledError:
            self.cancelled.emit()
        except Exception as exc:
            self.failed.emit(str(exc))
        else:
            self.succeeded.emit(result)


class GviMainWindow(QMainWindow):
    """Main desktop window for configuring and executing variant comparisons."""

    def __init__(self) -> None:
        super().__init__()
        self.setWindowTitle(f"Gene Variant Identifier v{__version__}")
        self.resize(840, 680)
        self._worker: _AnalysisWorker | None = None
        self._last_output_path: str | None = None

        root = QWidget(self)
        self.setCentralWidget(root)
        layout = QVBoxLayout(root)

        form = QFormLayout()
        layout.addLayout(form)

        # Pool directory
        self.pool_edit = QLineEdit()
        self.pool_edit.setObjectName("poolRootEdit")
        pool_browse = QPushButton("Browse...")
        pool_browse.clicked.connect(self._browse_pool_dir)
        pool_row = QHBoxLayout()
        pool_row.addWidget(self.pool_edit)
        pool_row.addWidget(pool_browse)
        form.addRow("Pool Directory:", pool_row)

        # Columns override
        self.columns_edit = QLineEdit()
        self.columns_edit.setObjectName("columnsEdit")
        self.columns_edit.setPlaceholderText("Comma-separated column keys (blank uses YAML)")
        form.addRow("Select Columns:", self.columns_edit)

        # Flagged genes workbook + details toggle
        self.flagged_edit = QLineEdit()
        self.flagged_edit.setObjectName("flaggedGenesEdit")
        flagged_browse = QPushButton("Browse...")
        flagged_browse.clicked.connect(self._browse_flagged_file)
        self.flagged_details_cb = QCheckBox("Include per-sheet details")
        self.flagged_details_cb.setObjectName("flaggedDetailsCheckbox")
        flagged_row = QHBoxLayout()
        flagged_row.addWidget(self.flagged_edit)
        flagged_row.addWidget(flagged_browse)
        flagged_row.addWidget(self.flagged_details_cb)
        form.addRow("Flagged Genes:", flagged_row)

        # Output format + path
        self.format_combo = QComboBox()
        self.format_combo.setObjectName("formatCombo")
        self.format_combo.addItems(sorted(registry.discover_exporters().keys()))
        idx = self.format_combo.findText("xlsx")
        if idx >= 0:
            self.format_combo.setCurrentIndex(idx)
        self.output_edit = QLineEdit()
        self.output_edit.setObjectName("outputPathEdit")
        self.output_edit.setPlaceholderText("Optional output path (defaults next to pool dir)")
        out_browse = QPushButton("Save As...")
        out_browse.clicked.connect(self._browse_output_file)
        out_row = QHBoxLayout()
        out_row.addWidget(self.format_combo)
        out_row.addWidget(self.output_edit)
        out_row.addWidget(out_browse)
        form.addRow("Output:", out_row)

        # Filter YAML editor + live validation
        filter_header = QHBoxLayout()
        filter_header.addWidget(QLabel("Filter Rules (YAML):"))
        load_yaml_btn = QPushButton("Load YAML...")
        load_yaml_btn.clicked.connect(self._browse_filter_yaml)
        filter_header.addStretch()
        filter_header.addWidget(load_yaml_btn)
        layout.addLayout(filter_header)

        self.filter_editor = QPlainTextEdit()
        self.filter_editor.setObjectName("filterYamlEditor")
        self.filter_editor.setPlaceholderText(
            "Optional YAML list of filter rules (or leave empty to auto-load pool YAML)."
        )
        self.filter_editor.textChanged.connect(self._on_filter_text_changed)
        layout.addWidget(self.filter_editor, stretch=2)

        self.validation_label = QLabel("No filters configured (all rows included).")
        self.validation_label.setObjectName("filterValidationLabel")
        layout.addWidget(self.validation_label)

        # Controls + progress
        controls = QHBoxLayout()
        self.run_btn = QPushButton("Run Analysis")
        self.run_btn.setObjectName("runButton")
        self.run_btn.clicked.connect(self._start_run)
        self.cancel_btn = QPushButton("Cancel")
        self.cancel_btn.setObjectName("cancelButton")
        self.cancel_btn.setEnabled(False)
        self.cancel_btn.clicked.connect(self._cancel_run)
        self.open_btn = QPushButton("Open Report")
        self.open_btn.setObjectName("openReportButton")
        self.open_btn.setEnabled(False)
        self.open_btn.clicked.connect(self._open_report)
        controls.addWidget(self.run_btn)
        controls.addWidget(self.cancel_btn)
        controls.addStretch()
        controls.addWidget(self.open_btn)
        layout.addLayout(controls)

        self.progress_bar = QProgressBar()
        self.progress_bar.setObjectName("progressBar")
        self.progress_bar.setRange(0, 100)
        layout.addWidget(self.progress_bar)

        self.status_label = QLabel("Ready.")
        self.status_label.setObjectName("statusLabel")
        layout.addWidget(self.status_label)

        # Results summary table
        self.summary_table = QTableWidget(0, 3)
        self.summary_table.setObjectName("summaryTable")
        self.summary_table.setHorizontalHeaderLabels(["Sheet / Table", "Rows", "Columns"])
        layout.addWidget(self.summary_table, stretch=1)

    def _browse_pool_dir(self) -> None:
        selected = QFileDialog.getExistingDirectory(self, "Select Pool Directory")
        if selected:
            self.pool_edit.setText(selected)
            cfg = load_initial_config(selected)
            if cfg:
                cols = cfg.get("Select Columns")
                if isinstance(cols, list) and not self.columns_edit.text().strip():
                    self.columns_edit.setText(", ".join(str(x) for x in cols))
                fg = cfg.get("Flagged Genes Path")
                if fg and not self.flagged_edit.text().strip():
                    self.flagged_edit.setText(str(fg))
                self.flagged_details_cb.setChecked(bool(cfg.get("Flagged Genes Details", False)))
                filters = cfg.get("Filters")
                if filters and not self.filter_editor.toPlainText().strip():
                    self.filter_editor.setPlainText(yaml.safe_dump(filters, sort_keys=False))

    def _browse_flagged_file(self) -> None:
        path, _ = QFileDialog.getOpenFileName(
            self, "Select Flagged Genes Workbook", "", "Excel Files (*.xlsx *.xls);;All Files (*)"
        )
        if path:
            self.flagged_edit.setText(path)

    def _browse_output_file(self) -> None:
        path, _ = QFileDialog.getSaveFileName(self, "Select Output Path")
        if path:
            self.output_edit.setText(path)

    def _browse_filter_yaml(self) -> None:
        path, _ = QFileDialog.getOpenFileName(
            self, "Load Filter YAML", "", "YAML Files (*.yaml *.yml);;All Files (*)"
        )
        if path:
            with open(path, encoding="utf-8") as fh:
                self.filter_editor.setPlainText(fh.read())

    def _on_filter_text_changed(self) -> None:
        ok, msg = validate_filters_yaml(self.filter_editor.toPlainText())
        self.validation_label.setText(msg)
        self.validation_label.setStyleSheet("color: green;" if ok else "color: red;")

    def _build_request(self) -> GuiRunRequest:
        raw_cols = [p.strip() for p in self.columns_edit.text().split(",") if p.strip()]
        raw_yaml = self.filter_editor.toPlainText()
        return GuiRunRequest(
            pool_root=self.pool_edit.text().strip(),
            filters_yaml_text=raw_yaml if raw_yaml.strip() else None,
            columns=raw_cols if raw_cols else None,
            flagged_genes_path=self.flagged_edit.text().strip() or None,
            flagged_gene_details=self.flagged_details_cb.isChecked(),
            output_path=self.output_edit.text().strip() or None,
            export_format=self.format_combo.currentText(),
        )

    def _start_run(self) -> None:
        ok, msg = validate_filters_yaml(self.filter_editor.toPlainText())
        if not ok:
            QMessageBox.warning(self, "Invalid Filter YAML", msg)
            return

        req = self._build_request()
        if not req.pool_root:
            QMessageBox.warning(self, "Missing Pool Directory", "Please select a pool directory.")
            return

        self.run_btn.setEnabled(False)
        self.cancel_btn.setEnabled(True)
        self.open_btn.setEnabled(False)
        self.progress_bar.setValue(0)
        self.summary_table.setRowCount(0)

        self._worker = _AnalysisWorker(req)
        self._worker.progress.connect(self._on_progress)
        self._worker.succeeded.connect(self._on_success)
        self._worker.failed.connect(self._on_failure)
        self._worker.cancelled.connect(self._on_cancelled)
        self._worker.start()

    def _cancel_run(self) -> None:
        if self._worker is not None:
            self._worker.cancel()
            self.status_label.setText("Cancelling...")

    def _on_progress(self, pct: int, message: str) -> None:
        self.progress_bar.setValue(pct)
        self.status_label.setText(message)

    def _on_success(self, result: GuiRunResult) -> None:
        self._last_output_path = result.output_path
        self.run_btn.setEnabled(True)
        self.cancel_btn.setEnabled(False)
        self.open_btn.setEnabled(True)
        self.status_label.setText(f"Saved: {result.output_path} ({result.elapsed_ms:.0f} ms)")

        self.summary_table.setRowCount(len(result.sheets))
        for row_idx, sheet in enumerate(result.sheets):
            self.summary_table.setItem(row_idx, 0, QTableWidgetItem(sheet.name))
            self.summary_table.setItem(row_idx, 1, QTableWidgetItem(str(sheet.rows)))
            self.summary_table.setItem(row_idx, 2, QTableWidgetItem(str(sheet.columns)))

    def _on_failure(self, message: str) -> None:
        self.run_btn.setEnabled(True)
        self.cancel_btn.setEnabled(False)
        self.status_label.setText("Failed.")
        QMessageBox.critical(self, "Analysis Error", message)

    def _on_cancelled(self) -> None:
        self.run_btn.setEnabled(True)
        self.cancel_btn.setEnabled(False)
        self.status_label.setText("Cancelled.")

    def _open_report(self) -> None:
        if self._last_output_path:
            QDesktopServices.openUrl(QUrl.fromLocalFile(self._last_output_path))


def launch_gui(argv: list[str] | None = None) -> int:
    app = QApplication(sys.argv if argv is None else argv)
    window = GviMainWindow()
    window.show()
    return int(app.exec())
