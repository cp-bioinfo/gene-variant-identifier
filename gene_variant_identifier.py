#!/usr/bin/env python3
"""Legacy entry point preserving `./gene_variant_identifier.py [pool_root]` usage."""

import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from gvi.cli import main as cli_main  # noqa: E402


def get_pool_root() -> str:
    try:
        from PySide6.QtCore import QCoreApplication
        from PySide6.QtWidgets import QApplication, QFileDialog
    except ImportError:
        try:
            from PyQt5.QtCore import QCoreApplication  # type: ignore[no-redef]
            from PyQt5.QtWidgets import QApplication, QFileDialog  # type: ignore[no-redef]
        except ImportError:
            print(
                "Error: No pool directory supplied and no Qt GUI toolkit installed.\n"
                "Pass a pool directory on the CLI (e.g. `gvi <pool_root>`) or install "
                "the optional GUI extra (`pip install 'gene-variant-identifier[gui]'`).",
                file=sys.stderr,
            )
            sys.exit(2)

    app = QApplication(sys.argv)
    pool_root = QFileDialog.getExistingDirectory(None, "Select Pool Directory")
    app.exit()
    QCoreApplication.processEvents()
    return pool_root


if __name__ == "__main__":
    if len(sys.argv) > 1:
        cli_main()
    else:
        selected = get_pool_root()
        if selected:
            cli_main([selected])
