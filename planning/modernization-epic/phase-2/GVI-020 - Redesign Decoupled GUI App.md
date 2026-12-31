# GVI-020: Redesign Decoupled GUI App

- **Status:** Backlog
- **Phase:** Phase 2 (UX, VCF Export & Ecosystem)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-013](../phase-1/GVI-013%20-%20Define%20Extensible%20Importer%20and%20Exporter%20Protocols%20and%20Harden%20Built-ins.md), [GVI-014](../phase-1/GVI-014%20-%20Build%20Modern%20CLI%20with%20Full%20Legacy%20YAML%20Compatibility.md)

## Motivation and expected outcome

The current GUI in `gene_variant_identifier.py` (lines 16–28) is a 13-line `PyQt5` `QFileDialog` that only picks a directory and then exits with no progress feedback, error display, filter editing, or results preview. It also pulls GPL v3 `PyQt5` into an MIT-licensed repository even for headless CLI runs.

A decoupled GUI (installed via an optional extra such as `gvi[gui]`) should call the core library API cleanly on a worker thread with progress reporting, readable error dialogs, and interactive configuration/result inspection.

## Pre-implementation spike (decision gate)

Before building the full UX overhaul, complete a short timeboxed decision spike covering:

1. **Toolkit choice:**
   - **Desktop native (`PySide6`):** Official Qt for Python, LGPL v3 (compatible with MIT distribution), Python 3.10–3.14 wheels. Best for offline desktop workflows on large local pool directories.
   - **Local web UI (`NiceGUI` / `Streamlit`) or TUI (`Textual`):** Faster to iterate for interactive tables, filter builders, and live rule previews, with lighter packaging.
2. **Target platforms:** `pysam` publishes binary wheels for Linux and macOS, **not Windows**. Confirm whether Windows desktop support is required (which would dictate WSL/container execution or a pure-Python VCF fallback).

## Acceptance criteria

- [ ] GUI code lives in an optional module/extra (`gvi[gui]`) with zero GUI imports required by core library or CLI.
- [ ] Minimum viable modernized UX:
  - Select pool root directory, filter YAML (or edit/validate rules with live feedback), output columns, optional flagged-genes workbook, and output destination.
  - Non-blocking background execution with per-stage progress updates and cancellation support.
  - Actionable error display on invalid inputs or config errors.
  - Summary preview (counts per pool, background, positional/gene candidates, flagged genes) and one-click open of exported report.
- [ ] Legacy no-arg launch (`gene-variant-identifier` with no path, or `gvi-gui`) launches the GUI cleanly when the `gui` extra is installed, and prints a clear install hint when it is not.
- [ ] Automated GUI tests exercise public signals, widget identifiers, and visible behavior (using `pytest-qt` for PySide6 or browser/app tests for web UI) without probing private attributes.

## Validation and delivery

- Automated GUI test suite plus manual visual sanity pass on Linux (and macOS/Windows if in scope).
- Land as focused commit(s) referencing `GVI-020`.
