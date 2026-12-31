from __future__ import annotations

import glob
import os
from collections.abc import Sequence
from typing import Any

import yaml

DEFAULT_CONFIG_FILENAME = "gene_variant_identifier.yaml"
LEGACY_CONFIG_FILENAME = "gene_compare.yaml"


class ConfigImporter:
    def __init__(
        self,
        path: str | Sequence[str] | None = None,
        filename: str = DEFAULT_CONFIG_FILENAME,
    ) -> None:
        if path is None:
            parts: list[str] = []
        elif isinstance(path, str):
            parts = [path]
        else:
            parts = list(path)

        candidates = (
            (filename, LEGACY_CONFIG_FILENAME)
            if filename == DEFAULT_CONFIG_FILENAME
            else (filename,)
        )
        self.config_file: str | None = None
        for candidate in candidates:
            relative_path = os.path.join(*parts, candidate)
            config_files = sorted(glob.glob(os.path.abspath(relative_path)))
            if config_files:
                self.config_file = config_files[0]
                break

    def load(self) -> dict[str, Any]:
        if not self.config_file:
            return {}
        with open(self.config_file, encoding="utf-8") as fh:
            loaded = yaml.safe_load(fh.read())
        return loaded if isinstance(loaded, dict) else {}
