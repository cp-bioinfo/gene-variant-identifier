#!/usr/bin/env python3
"""Legacy entry point preserving `./gene_variant_identifier.py [pool_root]` usage."""

import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from gvi.cli import main as cli_main  # noqa: E402
from gvi.gui import main as gui_main  # noqa: E402

if __name__ == "__main__":
    if len(sys.argv) > 1:
        cli_main()
    else:
        gui_main()
