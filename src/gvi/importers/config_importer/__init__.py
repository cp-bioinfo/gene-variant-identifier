from __future__ import annotations

import glob
import os
from collections.abc import Sequence
from typing import Any

import yaml


class ConfigImporter:
    def __init__(
        self,
        path: str | Sequence[str] | None = None,
        filename: str = "gene_variant_identifier.yaml",
    ) -> None:
        if path is None:
            parts: list[str] = []
        elif isinstance(path, str):
            parts = [path]
        else:
            parts = list(path)

        relative_path = os.path.join(*parts, filename)
        config_files = glob.glob(os.path.abspath(relative_path))
        self.config_file: str | None = config_files[0] if config_files else None

    def load(self) -> dict[str, Any]:
        if not self.config_file:
            return {}
        with open(self.config_file, encoding="utf-8") as fh:
            loaded = yaml.safe_load(fh.read())
        return loaded if isinstance(loaded, dict) else {}
