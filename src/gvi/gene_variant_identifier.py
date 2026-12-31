from __future__ import annotations

import glob
import logging
import os
import re
import time
from collections.abc import Mapping, Sequence
from typing import Any

import pandas as pd
from natsort import natsorted

from . import analysis, utils
from . import columns as c
from .filters import BooleanFilterTree
from .importers import ConfigImporter, FlaggedGenesImporter, SnpEffImporter, VcfImporter
from .protocols import ResultExporter, VariantImporter, VcfSourceProvenance
from .registry import create_exporter, discover_importers

logger = logging.getLogger(__name__)

CONFIG_FIELDS = {
    "FILTERS": "Filters",
    "SELECT_COLS": "Select Columns",
    "FLAGGED_GENES_PATH": "Flagged Genes Path",
    "FLAGGED_GENE_DETAILS": "Flagged Genes Details",
}


class GeneVariantIdentifier:
    def __init__(
        self,
        pool_root: str | os.PathLike[str],
        *,
        config: Mapping[str, Any] | None = None,
        filters: BooleanFilterTree | Sequence[Mapping[str, Any]] | None = None,
        select: Sequence[str] | None = None,
        flagged_genes_path: str | os.PathLike[str] | None = None,
        flagged_genes_details: bool | None = None,
        output_basename: str | os.PathLike[str] | None = None,
        exporter_format: str = "xlsx",
        exporter: ResultExporter | None = None,
        loaders: Sequence[VariantImporter] | None = None,
        gene_id_pattern: str | re.Pattern[str] | None = c.DEFAULT_GENE_ID_REGEX,
        hom_value: str = c.hom,
    ) -> None:
        pool_root_str = os.fspath(pool_root) if pool_root else ""
        if not pool_root_str or not os.path.isdir(pool_root_str):
            raise RuntimeError("Please call using a directory, not a specific file.")

        self.pool_root = pool_root_str
        self.hom_value = hom_value
        self.gene_id_pattern = gene_id_pattern

        pool_dirs = natsorted(next(os.walk(pool_root_str))[1])
        if not pool_dirs:
            raise RuntimeError(f"No pool sub-directories found in {pool_root_str}.")

        self.pool_dirs = pool_dirs
        self.config: dict[str, Any] = (
            dict(config) if config is not None else (ConfigImporter(pool_root_str).load() or {})
        )

        resolved_select = (
            list(select) if select is not None else self.config.get(CONFIG_FIELDS["SELECT_COLS"])
        )
        if resolved_select is None:
            resolved_select = []
        self._select = list(resolved_select)

        for col in self._select:
            if col not in c.COLUMN_KEYS:
                raise RuntimeError(
                    f"Selected column '{col}' not a recognized column key.\n"
                    f"Must be one of {c.COLUMN_KEYS}"
                )

        if isinstance(filters, BooleanFilterTree):
            self.data_filter = filters
        elif filters is not None:
            self.data_filter = BooleanFilterTree(filters)
        else:
            self.data_filter = BooleanFilterTree(self.config.get(CONFIG_FIELDS["FILTERS"]))

        if loaders is not None:
            self.loaders: list[VariantImporter] = list(loaders)
        else:
            self.loaders = self._build_default_loaders()

        self.loader_map: dict[tuple[str, str], VariantImporter] = {}
        self.last_results: dict[str, pd.DataFrame] | None = None
        for pool_dir in pool_dirs:
            for path, loader in self._loader_map(pool_dir).items():
                self.loader_map[path] = loader

        resolved_flagged_path = (
            os.fspath(flagged_genes_path)
            if flagged_genes_path is not None
            else self.config.get(CONFIG_FIELDS["FLAGGED_GENES_PATH"])
        )
        resolved_flagged_details = (
            flagged_genes_details
            if flagged_genes_details is not None
            else bool(self.config.get(CONFIG_FIELDS["FLAGGED_GENE_DETAILS"], False))
        )

        self.flagged_genes_loader: FlaggedGenesImporter | None = None
        if resolved_flagged_path:
            if os.path.isabs(resolved_flagged_path):
                self.flagged_genes_loader = FlaggedGenesImporter(
                    path=None,
                    filename=resolved_flagged_path,
                    details=resolved_flagged_details,
                    gene_id_pattern=gene_id_pattern,
                )
            else:
                self.flagged_genes_loader = FlaggedGenesImporter(
                    path=self.pool_root,
                    filename=resolved_flagged_path,
                    details=resolved_flagged_details,
                    gene_id_pattern=gene_id_pattern,
                )

        resolved_basename = (
            os.fspath(output_basename) if output_basename is not None else self.pool_root
        )
        self.exporter: ResultExporter = (
            exporter
            if exporter is not None
            else create_exporter(exporter_format, basename=resolved_basename)
        )

    def _build_default_loaders(self) -> list[VariantImporter]:
        instances: list[VariantImporter] = []
        for name, loader_cls in discover_importers().items():
            if loader_cls is VcfImporter:
                instances.append(
                    VcfImporter(
                        data_filter=self.data_filter,
                        select=self._select,
                        gene_id_pattern=self.gene_id_pattern,
                    )
                )
            elif loader_cls is SnpEffImporter:
                instances.append(
                    SnpEffImporter(
                        data_filter=self.data_filter,
                        select=self._select,
                    )
                )
            else:
                try:
                    instances.append(loader_cls(data_filter=self.data_filter, select=self._select))
                except Exception:
                    logger.exception("Failed instantiating plugin importer %r", name)
        return instances

    @property
    def vcf_provenance(self) -> list[VcfSourceProvenance]:
        records: list[VcfSourceProvenance] = []
        for loader in self.loaders:
            prov = getattr(loader, "provenance", None)
            if prov:
                records.extend(prov)
        return records

    def _loader_map(self, pool_dir: str) -> dict[tuple[str, str], VariantImporter]:
        filenames = glob.glob(os.path.abspath(os.path.join(self.pool_root, pool_dir, "*")))
        files = sorted(filter(os.path.isfile, filenames))

        loader_map: dict[tuple[str, str], VariantImporter] = {}
        for filename in files:
            loader = self._loader_for(filename)
            if loader is not None:
                loader_map[(pool_dir, filename)] = loader
        return loader_map

    def _loader_for(self, filename: str) -> VariantImporter | None:
        for loader in self.loaders:
            if loader.can_load(filename):
                return loader
        logger.warning("unable to identify file: %s", filename)
        return None

    def run(self) -> dict[str, pd.DataFrame]:
        """Load, filter, and analyze all pools into DataFrames without writing output files."""
        df = self.load_dataframes()
        pivots = self.analyse(df)
        self.last_results = pivots
        return pivots

    def apply(self) -> str:
        pivots = self.run()

        set_prov = getattr(self.exporter, "set_provenance", None)
        if callable(set_prov):
            from . import __version__

            filter_names = [r.name for r in self.data_filter.rules]
            set_prov(
                self.vcf_provenance,
                run_metadata={
                    "version": __version__,
                    "filters": ";".join(filter_names) if filter_names else "none",
                },
            )

        t0 = time.perf_counter()
        outfile = self.exporter.export(pivots)
        logger.info("export took %.1f ms total", (time.perf_counter() - t0) * 1000.0)
        return outfile

    def load_dataframes(self) -> pd.DataFrame:
        t0 = time.perf_counter()
        frames: list[pd.DataFrame] = []
        for (pool_dir, filename), loader in self.loader_map.items():
            loader_name = type(loader).__name__
            try:
                result = loader.import_as_dataframe(pool_dir, filename)
            except Exception as exc:
                raise RuntimeError(
                    f"{loader_name!r} generated an exception while loading "
                    f"{pool_dir!r}/{filename!r}: {exc}"
                ) from exc
            if result is not None:
                frames.append(result)

        df = utils.concat_frames(frames, merge_categories=True, ignore_index=True)
        logger.info("pool imports took %.1f ms total", (time.perf_counter() - t0) * 1000.0)
        return df

    def analyse(self, full_df: pd.DataFrame) -> dict[str, pd.DataFrame]:
        flagged_df = self.flagged_genes_loader.load() if self.flagged_genes_loader else None
        return analysis.analyse_variants(
            full_df,
            flagged_genes=flagged_df,
            include_flagged_summary=self.flagged_genes_loader is not None,
            hom_value=self.hom_value,
        )

    def add_flagged_genes(self, df: pd.DataFrame) -> pd.DataFrame:
        if not self.flagged_genes_loader:
            return df
        return analysis.merge_flagged_genes(df, self.flagged_genes_loader.load())

    @staticmethod
    def add_background_mutations(df: pd.DataFrame) -> pd.DataFrame:
        return analysis.add_background_mutations(df)

    @staticmethod
    def add_candidate_pos_mutations(df: pd.DataFrame) -> pd.DataFrame:
        return analysis.add_candidate_pos_mutations(df)

    @staticmethod
    def add_candidate_gene_mutations(df: pd.DataFrame) -> pd.DataFrame:
        return analysis.add_candidate_gene_mutations(df)

    @staticmethod
    def add_candidate_gene_hh_ratios(df: pd.DataFrame, hom_value: str = c.hom) -> pd.DataFrame:
        return analysis.add_candidate_gene_hh_ratios(df, hom_value=hom_value)

    @staticmethod
    def _add_hit_column(
        df: pd.DataFrame,
        title: str,
        intersect: list[str],
        count_by: str,
        agg: str = "nunique",
    ) -> pd.DataFrame:
        return analysis.add_hit_column(df, title, intersect, count_by, agg=agg)

    @staticmethod
    def _pivot(idx: list[str], pool: str, df: pd.DataFrame) -> pd.DataFrame:
        return analysis.pivot_pool(idx, pool, df)
