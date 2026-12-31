# GVI-020: Redesign Decoupled GUI App

- **Status:** Done
- **Phase:** Phase 2 (UX, VCF Export & Ecosystem)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-013](../phase-1/GVI-013%20-%20Define%20Extensible%20Importer%20and%20Exporter%20Protocols%20and%20Harden%20Built-ins.md), [GVI-014](../phase-1/GVI-014%20-%20Build%20Modern%20CLI%20with%20Full%20Legacy%20YAML%20Compatibility.md)

## Motivation and expected outcome

The current GUI in `gene_variant_identifier.py` (lines 16–28) is a 13-line `PyQt5` `QFileDialog` that only picks a directory and then exits with no progress feedback, error display, filter editing, or results preview. It also pulls GPL v3 `PyQt5` into an MIT-licensed repository even for headless CLI runs.

A decoupled GUI (installed via an optional extra such as `gvi[gui]`) should call the core library API cleanly on a worker thread with progress reporting, readable error dialogs, and interactive configuration/result inspection.

## Toolkit decision

- **Chosen toolkit:** **PySide6** (official Qt for Python, LGPL v3 — compatible with MIT distribution, pre-built wheels for Python 3.10–3.14) installed behind the optional `gui` extra (`gene-variant-identifier[gui]`).
- **Architecture:** Strict MVC separation — `src/gvi/gui/controller.py` holds all validation, config loading, progress reporting, cancellation, and summary logic with **zero Qt imports** (fully unit-tested headlessly), while `src/gvi/gui/app.py` implements `GviMainWindow` and background `QThread` execution.
- **Platform note:** `pysam` targets Linux and macOS (x86_64 & ARM64); Windows users run via WSL or Docker (`GVI-023`).

## Acceptance criteria

- [x] GUI code lives in `src/gvi/gui/` behind the optional `gui` extra (`gene-variant-identifier[gui]`) with zero GUI imports required by core library or CLI.
- [x] Modernized UX implemented in `GviMainWindow` + `controller.py`:
  - Pool directory selector (auto-loading legacy `gene_variant_identifier.yaml` defaults), live Pydantic-validated YAML filter editor, column override, flagged-genes picker + details toggle, format selector (`xlsx`, `vcf`, `vcf.gz`, `bcf`), and output destination picker.
  - Non-blocking `QThread` execution with stage progress updates and cancellation (`RunCancelledError`).
  - Actionable error dialogs on invalid inputs or config errors.
  - Interactive summary table showing sheet names, row counts, and column counts plus one-click Open Report button.
- [x] `gvi-gui` entry point and legacy no-arg `./gene_variant_identifier.py` launch the GUI when `PySide6` is installed, and print a clear install hint (exit code 2) when omitted.
- [x] Automated GUI controller & missing-extra tests pass cleanly (`tests/test_gui.py`).

## Validation and delivery

- Automated GUI test suite plus manual visual sanity pass on Linux (and macOS/Windows if in scope).
- Land as focused commit(s) referencing `GVI-020`.
