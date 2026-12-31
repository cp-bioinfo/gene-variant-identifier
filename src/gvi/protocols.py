"""Core protocols and provenance models for extensible importers and exporters."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

import pandas as pd


@dataclass(frozen=True)
class VcfSourceProvenance:
    """Captured header provenance from an imported VCF/BCF file."""

    pool: str
    path: str
    header_text: str
    contigs: tuple[str, ...]
    info_ids: tuple[str, ...]
    format_ids: tuple[str, ...]
    filter_ids: tuple[str, ...]
    samples: tuple[str, ...]


@runtime_checkable
class VariantImporter(Protocol):
    """Protocol implemented by variant file importers (VCF, SnpEff, custom plugins)."""

    def can_load(self, filename: str) -> bool:
        """Return True when this importer recognizes `filename`."""
        ...

    def import_as_dataframe(self, pool_dir: str, filename: str) -> pd.DataFrame | None:
        """Load variants from `filename` into a normalized DataFrame, or None if skipped."""
        ...


@runtime_checkable
class ResultExporter(Protocol):
    """Protocol implemented by result exporters (XLSX, future VCF, custom plugins)."""

    def export(self, dataframes: Mapping[str, pd.DataFrame]) -> str:
        """Write analyzed pool/summary tables and return the primary output path."""
        ...
