import glob
import logging
import os
import time

import pandas as pd
from natsort import natsorted

from . import columns as c
from . import utils
from .exporters import XlsxExporter
from .filters import BooleanFilterTree
from .importers import ConfigImporter, FlaggedGenesImporter, SnpEffImporter, VcfImporter

logger = logging.getLogger(__name__)

CONFIG_FIELDS = {
    "FILTERS": "Filters",
    "SELECT_COLS": "Select Columns",
    "FLAGGED_GENES_PATH": "Flagged Genes Path",
    "FLAGGED_GENE_DETAILS": "Flagged Genes Details",
}


class GeneVariantIdentifier:
    def __init__(self, pool_root):
        if not pool_root or not os.path.isdir(pool_root):
            raise RuntimeError("Please call using a directory, not a specific file.")

        self.pool_root = pool_root

        pool_dirs = natsorted(next(os.walk(pool_root))[1])

        if not pool_dirs:
            raise RuntimeError(f"No pool sub-directories found in {pool_root}.")

        self.pool_dirs = pool_dirs

        self.config = ConfigImporter(pool_root).load()

        self._select = self.config.get(CONFIG_FIELDS["SELECT_COLS"])

        for col in self._select:
            if col not in c.COLUMN_KEYS:
                raise RuntimeError(
                    f"Selected column '{col}' not a recognized column key.\n"
                    f"Must be one of {c.COLUMN_KEYS}"
                )

        self.data_filter = BooleanFilterTree(self.config.get(CONFIG_FIELDS["FILTERS"]))

        self.loaders = [
            VcfImporter(data_filter=self.data_filter, select=self._select),
            SnpEffImporter(data_filter=self.data_filter, select=self._select),
        ]

        self.loader_map = {}

        for pool_dir in pool_dirs:
            for path, loader in self._loader_map(pool_dir).items():
                self.loader_map[path] = loader

        flagged_genes_path = self.config.get(CONFIG_FIELDS["FLAGGED_GENES_PATH"])
        flagged_genes_details = self.config.get(CONFIG_FIELDS["FLAGGED_GENE_DETAILS"])

        self.flagged_genes_loader = None

        if flagged_genes_path:
            self.flagged_genes_loader = FlaggedGenesImporter(
                path=pool_root, filename=flagged_genes_path, details=flagged_genes_details
            )

        self.exporter = XlsxExporter(basename=pool_root)

    def _loader_map(self, pool_dir):
        filenames = glob.glob(os.path.abspath(os.path.join(self.pool_root, pool_dir, "*")))

        filenames = filter(os.path.isfile, filenames)

        loader_map = {}
        for filename in filenames:
            loader = self._loader_for(filename)
            if loader:
                loader_map[(pool_dir, filename)] = loader

        return loader_map

    def _loader_for(self, filename):
        for loader in self.loaders:
            if loader.can_load(filename):
                return loader
        logger.warning("unable to identify file: %s", filename)
        return None

    def apply(self):
        df = self.load_dataframes()

        pivots = self.analyse(df)

        t0 = time.perf_counter()
        outfile = self.exporter.export(pivots)
        logger.info("xlsx export took %.1f ms total", (time.perf_counter() - t0) * 1000.0)

        return outfile

    def load_dataframes(self):
        t0 = time.perf_counter()
        frames = []
        for (pool_dir, filename), loader in self.loader_map.items():
            loader_name = type(loader).__name__
            try:
                result = loader.import_as_dataframe(pool_dir, filename)
            except Exception as exc:
                raise RuntimeError(
                    f"{loader_name!r} generated an exception while loading {pool_dir!r}/{filename!r}: {exc}"
                ) from exc
            if result is not None:
                frames.append(result)

        df = utils.concat_frames(frames, merge_categories=True, ignore_index=True)
        logger.info("pool imports took %.1f ms total", (time.perf_counter() - t0) * 1000.0)
        return df

    def analyse(self, full_df):
        t0 = time.perf_counter()
        full_df = self.add_flagged_genes(full_df)

        full_df = self.add_background_mutations(full_df)

        full_df = self.add_candidate_pos_mutations(full_df)

        full_df = self.add_candidate_gene_mutations(full_df)

        full_df = self.add_candidate_gene_hh_ratios(full_df)

        logger.info("mutation analysis took %.1f ms", (time.perf_counter() - t0) * 1000.0)

        t1 = time.perf_counter()
        dfg = full_df.groupby(c.pool, observed=True)

        idx = [col for col in full_df.columns if col not in {c.sample, c.pool}]

        dfs = {}
        for pool in natsorted(dfg.groups.keys()):
            pool_df = dfg.get_group(pool)
            try:
                dfs[pool] = self._pivot(idx, pool, pool_df)
            except Exception as exc:
                raise RuntimeError(f"{pool!r} generated an exception: {exc}") from exc

        logger.info("pool splitting took %.1f ms total", (time.perf_counter() - t1) * 1000.0)

        t2 = time.perf_counter()
        dfs[c.COLUMNS[c.background].title] = (
            full_df[full_df[c.background] > 0]
            .sort_values(
                by=[c.background, c.chromo, c.pos, c.hh],
                ascending=[False, True, True, False],
            )
            .reset_index(drop=True)
        )

        dfs[c.COLUMNS[c.cand_pos].title] = (
            full_df[(full_df[c.cand_pos] > 0) & (full_df[c.background] == 0)]
            .sort_values(
                by=[c.cand_pos, c.chromo, c.pos, c.hh],
                ascending=[False, True, True, False],
            )
            .reset_index(drop=True)
        )

        dfs[c.COLUMNS[c.cand_gene].title] = (
            full_df[(full_df[c.cand_gene] > 0) & (full_df[c.background] == 0)]
            .sort_values(
                by=[c.cand_gene, c.chromo, c.pos, c.hh],
                ascending=[False, True, True, False],
            )
            .reset_index(drop=True)
        )

        if self.flagged_genes_loader and c.flagged_gene in full_df.columns:
            dfs[c.COLUMNS[c.flagged_gene].title] = (
                full_df[full_df[c.flagged_gene].astype(bool) & (full_df[c.background] == 0)]
                .sort_values(
                    by=[c.chromo, c.pos, c.hh],
                    ascending=[True, True, False],
                )
                .reset_index(drop=True)
            )

        logger.info("summary results took %.1f ms", (time.perf_counter() - t2) * 1000.0)

        return dfs

    def add_flagged_genes(self, df):
        if not self.flagged_genes_loader:
            return df

        flagged_genes = self.flagged_genes_loader.load()

        if flagged_genes is None or not len(flagged_genes):
            return df

        df = df.merge(flagged_genes, left_on=c.gene_id, right_index=True, how="left")
        for col in flagged_genes.columns:
            df[col] = df[col].astype("boolean").fillna(False).astype(bool)
        return df

    @staticmethod
    def add_background_mutations(df):
        return GeneVariantIdentifier._add_hit_column(df, c.background, [c.chromo, c.pos], c.pool)

    @staticmethod
    def add_candidate_pos_mutations(df):
        return GeneVariantIdentifier._add_hit_column(
            df, c.cand_pos, [c.pool, c.chromo, c.pos], c.sample
        )

    @staticmethod
    def add_candidate_gene_mutations(df):
        return GeneVariantIdentifier._add_hit_column(df, c.cand_gene, [c.gene_id], c.sample)

    @staticmethod
    def add_candidate_gene_hh_ratios(df, hom_value=c.hom):
        if df.empty:
            return df

        observed_values = set(df[c.hh].dropna().astype(str).unique())

        if hom_value not in observed_values:
            logger.warning(
                "%s not found in %s values: %s", hom_value, c.hh, sorted(observed_values)
            )
            return df

        is_hom = (df[c.hh].astype(str) == hom_value).astype(float)
        df_hh = is_hom.groupby(df[c.gene_id]).mean().to_frame(name=c.cand_gene_hom_ratio)

        return df.merge(df_hh, left_on=[c.gene_id], right_index=True, how="inner")

    @staticmethod
    def _add_hit_column(df, title, intersect, count_by, agg="nunique"):
        return df.merge(
            (df.groupby(intersect, observed=True)[count_by].agg(agg) - 1).to_frame(name=title),
            left_on=intersect,
            right_on=intersect,
            how="inner",
        )

    @staticmethod
    def _pivot(idx, pool, df):
        t0 = time.perf_counter()

        def agg(x):
            return len(x)

        df1 = df.pivot_table(
            index=idx,
            columns=[c.sample],
            aggfunc=agg,
            fill_value=0,
            observed=True,
        )

        # In pandas 2+/3+, pivot_table without explicit `values` produces a MultiIndex
        # columns level (e.g. ('pool', sample)) when an extra non-index column exists.
        if isinstance(df1.columns, pd.MultiIndex) and df1.columns.nlevels == 2:
            df1.columns = df1.columns.get_level_values(-1)

        df2 = df1.sort_values(
            by=[c.chromo, c.pos, c.hh],
            ascending=[True, True, False],
        )

        result = utils.reset_categorical_index(df2)

        logger.info("splitting %s took %.1f ms", pool, (time.perf_counter() - t0) * 1000.0)

        return result
