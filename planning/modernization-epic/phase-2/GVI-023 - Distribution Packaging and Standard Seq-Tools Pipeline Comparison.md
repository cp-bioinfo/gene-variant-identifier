# GVI-023: Distribution Packaging and Standard Seq-Tools Pipeline Comparison

- **Status:** Backlog
- **Phase:** Phase 2 (UX, VCF Export & Ecosystem)
- **Parent:** [GVI-001 - Gene Variant Modernization Epic](../GVI-001%20-%20Gene%20Variant%20Modernization%20Epic.md)
- **Blocked by:** [GVI-010](../phase-1/GVI-010%20-%20Adopt%20Modern%20Python%20Packaging,%20src%20Layout,%20uv,%20and%20CI.md), [GVI-014](../phase-1/GVI-014%20-%20Build%20Modern%20CLI%20with%20Full%20Legacy%20YAML%20Compatibility.md), [GVI-015](../phase-1/GVI-015%20-%20Update%20Documentation,%20Provenance%20Logging,%20and%20Contributor%20Guides.md)

## Motivation and expected outcome

Once Phase 1 delivers a clean, tested Python 3.12+ library and CLI, two follow-on deliverables make the project easy to adopt in real bioinformatics environments and transparent about its tradeoffs:

1. **Distribution packaging:** Publishable sdist/wheel metadata (PyPI-ready), a working `Dockerfile` (note `Makefile` currently references `docker build .` with no `Dockerfile`), and an optional Bioconda recipe draft so bioinformaticians can install via `pip`/`uv`, container, or `conda`.
2. **Standard seq-tools comparison (bonus task):** A reproducible, documented example showing how the core multi-pool filtering/comparison logic maps onto a piped pipeline of standard bioinformatics CLI tools (e.g., `bcftools` + `SnpSift` + `awk`/`duckdb`) on the same synthetic fixture dataset, noting where GVI adds value (human-readable formatted Excel workbooks, flagged-gene joins, YAML rule configs, non-CLI ergonomics) and where standard tools shine (streaming multi-GB cohorts).

## Acceptance criteria

- [ ] Clean multi-stage `Dockerfile` building and running the installed wheel cleanly (`docker build .` succeeds and passes a CLI smoke test against fixtures).
- [ ] PyPI metadata completeness verified (`uv build` + package metadata / `twine check` or equivalent; actual publishing remains an explicit manual/authorized step).
- [ ] Optional Bioconda `meta.yaml` / `recipe.yaml` draft verified for dependency alignment.
- [ ] Reproducible seq-tools comparison document/script under `docs/` or `examples/` comparing outputs on the synthetic test fixture.

## Validation and delivery

- Wheel check + container smoke test pass locally; comparison script outputs match candidate sets on the synthetic fixture.
- Land as focused commit(s) referencing `GVI-023`.
