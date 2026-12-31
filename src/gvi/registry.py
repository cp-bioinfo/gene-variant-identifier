"""Built-in and entry-point plugin discovery for importers and exporters."""

from __future__ import annotations

import logging
from functools import partial
from importlib import metadata
from typing import Any

from gvi.exporters import VcfExporter, XlsxExporter
from gvi.importers import SnpEffImporter, VcfImporter

logger = logging.getLogger(__name__)

IMPORTER_ENTRY_POINT_GROUP = "gvi.importers"
EXPORTER_ENTRY_POINT_GROUP = "gvi.exporters"

BUILTIN_IMPORTERS: dict[str, Any] = {
    "vcf": VcfImporter,
    "snpeff": SnpEffImporter,
}

BUILTIN_EXPORTERS: dict[str, Any] = {
    "xlsx": XlsxExporter,
    "vcf": partial(VcfExporter, output_format="vcf"),
    "vcf.gz": partial(VcfExporter, output_format="vcf.gz"),
    "bcf": partial(VcfExporter, output_format="bcf"),
}


def _load_entry_points(group: str) -> dict[str, Any]:
    discovered: dict[str, Any] = {}
    for ep in metadata.entry_points(group=group):
        try:
            discovered[ep.name] = ep.load()
        except Exception:
            logger.exception("Failed loading entry point %s:%s", group, ep.name)
    return discovered


def discover_importers() -> dict[str, Any]:
    """Return built-in plus installed `gvi.importers` entry-point importer classes."""
    registry: dict[str, Any] = dict(BUILTIN_IMPORTERS)
    registry.update(_load_entry_points(IMPORTER_ENTRY_POINT_GROUP))
    return registry


def discover_exporters() -> dict[str, Any]:
    """Return built-in plus installed `gvi.exporters` entry-point exporter classes."""
    registry: dict[str, Any] = dict(BUILTIN_EXPORTERS)
    registry.update(_load_entry_points(EXPORTER_ENTRY_POINT_GROUP))
    return registry


def create_exporter(format_name: str, basename: str, **kwargs: Any) -> Any:
    """Instantiate a registered exporter by name (case-insensitive)."""
    key = format_name.strip().lower()
    exporters = discover_exporters()
    if key not in exporters:
        available = ", ".join(sorted(exporters))
        raise ValueError(f"Unknown exporter format {format_name!r}. Available: {available}")
    return exporters[key](basename=basename, **kwargs)
