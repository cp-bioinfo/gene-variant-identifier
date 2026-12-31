# GVI-008: Fix File Handle Leaks and Python 3.12+ Regex Syntax Warnings

- **Status:** Backlog
- **Phase:** Bugs (target: Phase 1)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-002](../phase-0/GVI-002%20-%20Capture%20Golden%20Baseline%20on%20Legacy%20Python%203.6%20Oracle.md)
- **Blocks:** [GVI-011](../phase-1/GVI-011%20-%20Upgrade%20Core%20Runtime%20to%20Python%203.12-3.14,%20Pandas%202.3-3.0,%20and%20NumPy%202.md)

## Motivation and expected outcome

Three small hygiene defects cause resource leaks or warnings on modern Python:

1. `lib/importers/config_importer/__init__.py` (line 20) calls `open(self.config_file).read()` without a context manager, leaking the file descriptor.
2. `lib/importers/vcf_importer/__init__.py` (lines 46–96) opens `VariantFile(filename)` and has five early `return None` paths before `vcf_in.close()` at line 159, leaking open `htslib` file handles whenever a VCF header fails validation.
3. Invalid escape sequences in non-raw string literals emit `SyntaxWarning` in Python 3.12+ (`'\s+'` in `lib/exporters/xlsx_exporter/__init__.py` line 90; `'\.'` in `lib/importers/snp_eff_importer/__init__.py` line 12).

## Acceptance criteria

- [ ] `ConfigImporter.load()` opens files with `with open(..., encoding="utf-8") as f:`.
- [ ] `VcfImporter.import_as_dataframe()` uses `with VariantFile(filename) as vcf_in:` (or `try/finally`) so handles always close on early return or exception.
- [ ] All regex literals use raw strings (`r"..."`), and importing/running the test suite under `python -W error::SyntaxWarning -W error::ResourceWarning` produces zero warnings from project code.

## Validation and delivery

- Run pytest with `-W error::SyntaxWarning -W error::ResourceWarning` against config, SnpEff, VCF (including rejected headers), and XLSX exporter tests.
- Land as a standalone commit referencing `GVI-008`.
