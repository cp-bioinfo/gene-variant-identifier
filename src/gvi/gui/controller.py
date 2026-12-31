"""Toolkit-independent GUI controller for Gene Variant Identifier.

Contains zero Qt imports so all validation, progress reporting, cancellation,
and summary logic can be tested headlessly in environments without PySide6.
"""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import yaml

from gvi import GeneVariantIdentifier, __version__
from gvi import columns as c
from gvi.filters import BooleanFilterTree, FilterConfigError
from gvi.importers import ConfigImporter


class RunCancelledError(RuntimeError):
    """Raised when a user cancels an in-progress GUI analysis run."""


@dataclass(frozen=True)
class SheetSummary:
    name: str
    rows: int
    columns: int


@dataclass(frozen=True)
class GuiRunResult:
    output_path: str
    sheets: tuple[SheetSummary, ...]
    elapsed_ms: float
    vcf_sources: int


@dataclass
class GuiRunRequest:
    pool_root: str
    filters_yaml_text: str | None = None
    filters_path: str | None = None
    columns: list[str] | None = None
    flagged_genes_path: str | None = None
    flagged_gene_details: bool | None = None
    output_path: str | None = None
    export_format: str = "xlsx"
    gene_id_pattern: str | None = None
    hom_value: str = c.hom


def validate_filters_yaml(text: str) -> tuple[bool, str]:
    """Validate YAML filter rules text and return `(is_valid, status_message)`."""
    stripped = text.strip()
    if not stripped:
        return True, "No filters configured (all rows included)."
    try:
        loaded = yaml.safe_load(stripped)
    except yaml.YAMLError as exc:
        return False, f"YAML syntax error: {exc}"

    try:
        if loaded is None:
            tree = BooleanFilterTree([])
        elif isinstance(loaded, list):
            tree = BooleanFilterTree(loaded)
        elif isinstance(loaded, dict):
            rules = loaded.get("Filters")
            if rules is None:
                tree = BooleanFilterTree([])
            elif not isinstance(rules, list):
                return False, "Expected a list under 'Filters:'."
            else:
                tree = BooleanFilterTree(rules)
        else:
            return False, f"Expected a YAML list or mapping, got {type(loaded).__name__}."
    except FilterConfigError as exc:
        return False, str(exc)

    return True, f"Valid configuration ({len(tree.rules)} rule(s))."


def load_initial_config(pool_root: str) -> dict[str, Any]:
    """Load auto-discovered `<pool_root>/gene_variant_identifier.yaml` for GUI defaults."""
    if not pool_root or not os.path.isdir(pool_root):
        return {}
    return ConfigImporter(pool_root).load()


def _resolve_filter_tree(request: GuiRunRequest) -> BooleanFilterTree | None:
    if request.filters_yaml_text is not None:
        stripped = request.filters_yaml_text.strip()
        if not stripped:
            return BooleanFilterTree([])
        loaded = yaml.safe_load(stripped)
        if loaded is None:
            return BooleanFilterTree([])
        if isinstance(loaded, list):
            return BooleanFilterTree(loaded)
        if isinstance(loaded, dict):
            rules = loaded.get("Filters")
            if rules is None:
                return BooleanFilterTree([])
            if not isinstance(rules, list):
                raise FilterConfigError("Expected a list under 'Filters:'.")
            return BooleanFilterTree(rules)
        raise FilterConfigError(f"Unsupported filter YAML root type: {type(loaded).__name__}")

    if request.filters_path:
        return BooleanFilterTree.from_yaml(request.filters_path)
    return None


def _check_cancelled(cancel_event: threading.Event | None) -> None:
    if cancel_event is not None and cancel_event.is_set():
        raise RunCancelledError("Analysis cancelled by user.")


def run_analysis(
    request: GuiRunRequest,
    *,
    progress_cb: Callable[[int, str], None] | None = None,
    cancel_event: threading.Event | None = None,
) -> GuiRunResult:
    """Execute a full GVI analysis run with stage progress and cancellation support."""

    def _emit(pct: int, message: str) -> None:
        if progress_cb is not None:
            progress_cb(pct, message)

    t0 = time.perf_counter()
    _check_cancelled(cancel_event)
    _emit(10, "Validating configuration...")

    filter_tree = _resolve_filter_tree(request)
    gene_pattern = (
        c.DEFAULT_GENE_ID_REGEX if request.gene_id_pattern is None else request.gene_id_pattern
    )

    identifier = GeneVariantIdentifier(
        request.pool_root,
        filters=filter_tree,
        select=request.columns,
        flagged_genes_path=request.flagged_genes_path,
        flagged_genes_details=request.flagged_gene_details,
        output_basename=request.output_path,
        exporter_format=request.export_format,
        gene_id_pattern=gene_pattern,
        hom_value=request.hom_value,
    )

    _check_cancelled(cancel_event)
    _emit(35, f"Importing variants from {len(identifier.loader_map)} file(s)...")
    df = identifier.load_dataframes()

    _check_cancelled(cancel_event)
    _emit(65, "Analyzing background and candidate mutations...")
    pivots = identifier.analyse(df)

    set_prov = getattr(identifier.exporter, "set_provenance", None)
    if callable(set_prov):
        filter_names = [r.name for r in identifier.data_filter.rules]
        set_prov(
            identifier.vcf_provenance,
            run_metadata={
                "version": __version__,
                "filters": ";".join(filter_names) if filter_names else "none",
            },
        )

    _check_cancelled(cancel_event)
    _emit(85, f"Exporting {request.export_format} report...")
    outfile = identifier.exporter.export(pivots)

    summaries = tuple(
        SheetSummary(name=name, rows=int(frame.shape[0]), columns=int(frame.shape[1]))
        for name, frame in pivots.items()
    )
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    _emit(100, f"Done in {elapsed_ms:.0f} ms")

    return GuiRunResult(
        output_path=outfile,
        sheets=summaries,
        elapsed_ms=elapsed_ms,
        vcf_sources=len(identifier.vcf_provenance),
    )
