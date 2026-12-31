# Extending Importers and Exporters

Gene Variant Identifier defines lightweight `typing.Protocol` interfaces in `gvi.protocols` and discovers plugins via standard Python `importlib.metadata.entry_points`.

## Protocols

### `VariantImporter`

Any class providing `can_load(filename: str) -> bool` and `import_as_dataframe(pool_dir: str, filename: str) -> pd.DataFrame | None` satisfies `gvi.protocols.VariantImporter`:

```python
import pandas as pd
from gvi import columns as c
from gvi.filters import BooleanFilterTree


class CustomTsvImporter:
    def __init__(self, data_filter: BooleanFilterTree | None = None, select: list[str] | None = None):
        self._filter = data_filter
        self._select = select

    def can_load(self, filename: str) -> bool:
        return filename.endswith(".custom.tsv")

    def import_as_dataframe(self, pool_dir: str, filename: str) -> pd.DataFrame | None:
        df = pd.read_csv(filename, sep="\t")
        df[c.pool] = pd.Categorical([pool_dir] * len(df))
        df[c.sample] = pd.Categorical([filename] * len(df))
        if self._filter is not None:
            df = self._filter.apply(df)
        return df
```

### `ResultExporter`

Any class providing `export(dataframes: Mapping[str, pd.DataFrame]) -> str` satisfies `gvi.protocols.ResultExporter`:

```python
from collections.abc import Mapping
from pathlib import Path
import pandas as pd


class CsvDirectoryExporter:
    def __init__(self, basename: str) -> None:
        self.basename = basename

    def export(self, dataframes: Mapping[str, pd.DataFrame]) -> str:
        out_dir = Path(self.basename)
        out_dir.mkdir(parents=True, exist_ok=True)
        for name, frame in dataframes.items():
            safe = name.replace(":", "_").replace(" ", "_")
            frame.to_csv(out_dir / f"{safe}.csv", index=False)
        return str(out_dir)
```

## Registering plugins

### Option 1: Direct Python injection

```python
from gvi import GeneVariantIdentifier

gvi = GeneVariantIdentifier(
    "experiment_pools",
    loaders=[CustomTsvImporter()],
    exporter=CsvDirectoryExporter("out_csv"),
)
gvi.apply()
```

### Option 2: Third-party package entry points

Expose your classes in your package's `pyproject.toml`:

```toml
[project.entry-points."gvi.importers"]
custom_tsv = "my_pkg.importers:CustomTsvImporter"

[project.entry-points."gvi.exporters"]
csv_dir = "my_pkg.exporters:CsvDirectoryExporter"
```

Once installed in the same environment, `gvi --format csv_dir experiment_pools/` and automatic file detection pick them up automatically.

## Pure in-memory analysis

If you already hold a DataFrame and want to bypass filesystem I/O, call `gvi.analysis.analyse_variants(df)` directly.

## VCF header provenance

`VcfImporter` captures a `gvi.protocols.VcfSourceProvenance` record (full header text, contigs, `INFO`/`FORMAT`/`FILTER` definitions, samples, pool, and path) for each imported VCF file, accessible via `identifier.vcf_provenance`. Downstream VCF exporters can carry forward upstream headers and append GVI provenance records.
