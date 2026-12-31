"""Decoupled GUI package for Gene Variant Identifier (optional `PySide6` extra)."""

from __future__ import annotations

import sys

from .controller import (
    GuiRunRequest,
    GuiRunResult,
    RunCancelledError,
    SheetSummary,
    load_initial_config,
    run_analysis,
    validate_filters_yaml,
)


def main(argv: list[str] | None = None) -> None:
    try:
        from .app import launch_gui
    except ImportError as exc:
        print(
            "Error: PySide6 is required to launch the desktop GUI.\n"
            "Install the optional GUI extra: pip install 'gene-variant-identifier[gui]'\n"
            "Or run headlessly via the CLI: gvi <pool_root>",
            file=sys.stderr,
        )
        raise SystemExit(2) from exc

    raise SystemExit(launch_gui(argv))


__all__ = [
    "GuiRunRequest",
    "GuiRunResult",
    "RunCancelledError",
    "SheetSummary",
    "load_initial_config",
    "main",
    "run_analysis",
    "validate_filters_yaml",
]
