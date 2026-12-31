"""Backward-compatibility shim for legacy `from lib import ...` scripts.

New code should import from `gvi` directly. This module is not included in
built distributions.
"""

import os
import sys

_SRC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from gvi import (  # noqa: E402
    GeneVariantIdentifier,
    columns,
    exporters,
    filters,
    importers,
    utils,
)

__all__ = [
    "GeneVariantIdentifier",
    "columns",
    "exporters",
    "filters",
    "importers",
    "utils",
]
