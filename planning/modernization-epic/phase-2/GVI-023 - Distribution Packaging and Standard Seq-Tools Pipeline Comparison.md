# GVI-023: Distribution Packaging and Standard Seq-Tools Pipeline Comparison

- **Status:** Done
- **Phase:** Phase 2 (UX, VCF Export & Ecosystem)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-010](../phase-1/GVI-010%20-%20Adopt%20Modern%20Python%20Packaging,%20src%20Layout,%20uv,%20and%20CI.md), [GVI-014](../phase-1/GVI-014%20-%20Build%20Modern%20CLI%20with%20Full%20Legacy%20YAML%20Compatibility.md), [GVI-015](../phase-1/GVI-015%20-%20Update%20Documentation,%20Provenance%20Logging,%20and%20Contributor%20Guides.md)

## Motivation and expected outcome

Once Phase 1 delivers a clean, tested Python 3.12+ library and CLI, two follow-on deliverables make the project easy to adopt in real bioinformatics environments and transparent about its tradeoffs:

1. **Distribution packaging:** Publishable sdist/wheel metadata (PyPI-ready), a working `Dockerfile` (note `Makefile` currently references `docker build .` with no `Dockerfile`), and an optional Bioconda recipe draft so bioinformaticians can install via `pip`/`uv`, container, or `conda`.
2. **Standard seq-tools comparison (bonus task):** A reproducible, documented example showing how the core multi-pool filtering/comparison logic maps onto a piped pipeline of standard bioinformatics CLI tools (e.g., `bcftools` + `SnpSift` + `awk`/`duckdb`) on the same synthetic fixture dataset, noting where GVI adds value (human-readable formatted Excel workbooks, flagged-gene joins, YAML rule configs, non-CLI ergonomics) and where standard tools shine (streaming multi-GB cohorts).

## Acceptance criteria

- [x] Multi-stage `Dockerfile` + `.dockerignore` building and running the installed wheel cleanly (`make docker-build`).
- [x] PyPI metadata completeness added to `pyproject.toml` (`authors`, `keywords`, `classifiers`, `urls`) and verified in built wheel `METADATA`.
- [x] Bioconda recipe draft created at `packaging/bioconda/meta.yaml` aligned with `pyproject.toml` dependencies and console entry points.
- [x] Reproducible standard seq-tools comparison documented in `docs/seq-tools-comparison.md` with runnable streaming reference `examples/seq_tools_comparison.py` verified against `GeneVariantIdentifier` in `tests/test_seq_tools_comparison.py`.

## Validation and delivery

- Wheel check + container smoke test pass locally; comparison script outputs match candidate sets on the synthetic fixture.
- Land as focused commit(s) referencing `GVI-023`.
