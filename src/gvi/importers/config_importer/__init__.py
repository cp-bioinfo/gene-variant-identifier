import os
import glob
import yaml


class ConfigImporter(object):
    def __init__(self, path=None, filename="gene_variant_identifier.yaml"):
        if path is None:
            path = []
        elif not isinstance(path, list) and not isinstance(path, tuple):
            path = [path]

        relative_path = os.path.join(*path, filename)

        config_files = glob.glob(os.path.abspath(relative_path))

        self.config_file = config_files[0] if config_files else None

    def load(self):
        if not self.config_file:
            return {}
        with open(self.config_file, "r", encoding="utf-8") as fh:
            return yaml.safe_load(fh.read())
