# GVI-001: Gene Variant Identifier Modernization Initiative

- **Status:** In Progress (Planning complete; Phase 0 ready to start)
- **Delivery model:** Commit-level progression (plan-then-act narrative in git history; standalone commit(s) per ticket)

## Motivation and expected outcome

Gene Variant Identifier was originally written against Python 3.6, pandas 0.23.4, NumPy 1.15.1, pysam 0.15.0, and PyQt5 5.11.2, and has zero automated tests. Because the tool is referenced in published research, modernizing it to current scientific Python standards (SPEC 0: Python 3.12–3.14, pandas 2.3–3.0, NumPy 2.x, `uv`, `pyproject.toml`, typed APIs, extensible I/O, and CI) must preserve published userspace contracts and record every intentional behavioral fix explicitly.

## Non-negotiable guardrails & confirmed invariants

1. **Preserve published userspace:** Capture golden characterization baselines from the unmodified Python 3.6 oracle (`GVI-002`) before altering any production code. Keep legacy `<pool_root>/gene_variant_identifier.yaml` discovery and `./gene_variant_identifier.py <pool_root>` invocation working.
2. **Confirmed analysis semantics:**
   - `background`: distinct pools (`nunique - 1`) sharing `(chromo, pos)`.
   - `cand_pos`: distinct samples (`nunique - 1`) sharing `(pool, chromo, pos)` **within each pool**.
   - `cand_gene`: distinct samples (`nunique - 1`) sharing `gene_id` **across all pools**.
   - `cand_gene_hom_ratio`: fraction of rows per `gene_id` with `hh == 'Hom'`.
3. **Separate structural refactors from bug fixes:** Every pre-existing defect has a standalone ticket under `bugs/` (`GVI-003`–`GVI-008`) so behavioral deltas are explicit in tests, commit history, and changelog.
4. **VCF provenance:** VCF inputs retain source headers and VCF outputs carry forward upstream provenance plus GVI processing metadata (`GVI-013`, `GVI-021`).
5. **Packaging posture:** Start as a single `src/`-layout package with optional extras (`gui`, `xls`) and a strictly domain-free `filters/` subpackage so standalone extraction remains a cheap option (`GVI-010`, `GVI-022`).

## Roadmap & ticket index

### Completed setup
- [x] Deep roadmap/codebase review and dependency audit (Task 0)
- [x] Update `AGENTS.md` summary and repository navigation table (Task 0.5)
- [x] Flesh out modernization ticket hierarchy and standalone bug tickets (Task 1)

### Phase 0 — Golden Baseline & Safety Net
- [ ] [GVI-002: Capture Golden Baseline on Legacy Python 3.6 Oracle](phase-0/GVI-002%20-%20Capture%20Golden%20Baseline%20on%20Legacy%20Python%203.6%20Oracle.md) — **Ready** (`blocks` all bug fixes and Phase 1 runtime work)

### Standalone Bug Tickets (each blocked by `GVI-002`)
- [ ] [GVI-003: Fix BooleanFilterTree Exclude De Morgan Logic and Implement NOT](bugs/GVI-003%20-%20Fix%20BooleanFilterTree%20Exclude%20De%20Morgan%20Logic%20and%20Implement%20NOT.md) — **Backlog** (`relates to` `GVI-012`)
- [ ] [GVI-004: Fix XlsxExporter Autofilter Off-by-One and Sheet Name Truncation](bugs/GVI-004%20-%20Fix%20XlsxExporter%20Autofilter%20Off-by-One%20and%20Sheet%20Name%20Truncation.md) — **Backlog** (`blocks` `GVI-013`)
- [ ] [GVI-005: Fix VcfImporter Schema Fallback and Annotation Handling Bugs](bugs/GVI-005%20-%20Fix%20VcfImporter%20Schema%20Fallback%20and%20Annotation%20Handling%20Bugs.md) — **Backlog** (`blocks` `GVI-013`, `GVI-021`)
- [ ] [GVI-006: Fix Unsigned Integer Sentinel Overflow Under NumPy 2](bugs/GVI-006%20-%20Fix%20Unsigned%20Integer%20Sentinel%20Overflow%20Under%20NumPy%202.md) — **Backlog** (`blocks` `GVI-011`)
- [ ] [GVI-007: Fix Candidate Gene HH Ratio Unobserved Category Handling](bugs/GVI-007%20-%20Fix%20Candidate%20Gene%20HH%20Ratio%20Unobserved%20Category%20Handling.md) — **Backlog** (`blocks` `GVI-011`)
- [ ] [GVI-008: Fix File Handle Leaks and Python 3.12 Syntax Warnings](bugs/GVI-008%20-%20Fix%20File%20Handle%20Leaks%20and%20Python%203.12%20Syntax%20Warnings.md) — **Backlog** (`blocks` `GVI-011`)

### Phase 1 — Modern Python/Pandas Core, Packaging & CLI
- [ ] [GVI-010: Adopt Modern Python Packaging, `src/` Layout, `uv`, and CI](phase-1/GVI-010%20-%20Adopt%20Modern%20Python%20Packaging,%20src%20Layout,%20uv,%20and%20CI.md) — **Ready**
- [ ] [GVI-011: Upgrade Core Runtime to Python 3.12–3.14, Pandas 2.3–3.0, and NumPy 2](phase-1/GVI-011%20-%20Upgrade%20Core%20Runtime%20to%20Python%203.12-3.14,%20Pandas%202.3-3.0,%20and%20NumPy%202.md) — **Backlog** (`blocked by` `GVI-002`, `GVI-006`, `GVI-007`, `GVI-008`, `GVI-010`)
- [ ] [GVI-012: Harden Declarative Filter Engine with Typed Validation and Diagnostics](phase-1/GVI-012%20-%20Harden%20Declarative%20Filter%20Engine%20with%20Typed%20Validation%20and%20Diagnostics.md) — **Backlog** (`blocked by` `GVI-003`, `GVI-011`)
- [ ] [GVI-013: Define Extensible Importer and Exporter Protocols and Harden Built-ins](phase-1/GVI-013%20-%20Define%20Extensible%20Importer%20and%20Exporter%20Protocols%20and%20Harden%20Built-ins.md) — **Backlog** (`blocked by` `GVI-004`, `GVI-005`, `GVI-011`)
- [ ] [GVI-014: Build Modern CLI with Full Legacy YAML Compatibility](phase-1/GVI-014%20-%20Build%20Modern%20CLI%20with%20Full%20Legacy%20YAML%20Compatibility.md) — **Backlog** (`blocked by` `GVI-012`, `GVI-013`)
- [ ] [GVI-015: Update Documentation, Provenance Logging, and Contributor Guides](phase-1/GVI-015%20-%20Update%20Documentation,%20Provenance%20Logging,%20and%20Contributor%20Guides.md) — **Backlog** (`blocked by` `GVI-013`, `GVI-014`)

### Phase 2 — UX, VCF Export & Ecosystem
- [ ] [GVI-020: Redesign Decoupled GUI App](phase-2/GVI-020%20-%20Redesign%20Decoupled%20GUI%20App.md) — **Backlog** (`blocked by` `GVI-013`, `GVI-014`)
- [ ] [GVI-021: Implement Provenance-Preserving VCF Exporter](phase-2/GVI-021%20-%20Implement%20Provenance-Preserving%20VCF%20Exporter.md) — **Backlog** (`blocked by` `GVI-005`, `GVI-013`)
- [ ] [GVI-022: Evaluate Pandas Accessor, Query-String Filters, and Standalone Extraction](phase-2/GVI-022%20-%20Evaluate%20Pandas%20Accessor%20and%20Query-String%20Filter%20Extensions.md) — **Backlog** (`blocked by` `GVI-012`)
- [ ] [GVI-023: Distribution Packaging and Standard Seq-Tools Pipeline Comparison](phase-2/GVI-023%20-%20Distribution%20Packaging%20and%20Standard%20Seq-Tools%20Pipeline%20Comparison.md) — **Backlog** (`blocked by` `GVI-010`, `GVI-014`, `GVI-015`)

## Recommended commit execution order

```text
GVI-002 (golden baseline on Py3.6 oracle)
  ├── GVI-010 (pyproject.toml, src/, uv, ruff, mypy, pytest, CI)
  ├── GVI-006, GVI-007, GVI-008 (NumPy 2 / pandas 3 / Py3.12 blocker bug fixes)
  └── GVI-011 (Python 3.12–3.14 + pandas 2.3→3.0 + NumPy 2 runtime upgrade)
        ├── GVI-003 -> GVI-012 (filter De Morgan fix -> typed filter engine)
        ├── GVI-004, GVI-005 -> GVI-013 (XLSX/VCF bug fixes -> protocols + VCF provenance capture)
        └── GVI-014 (CLI + legacy YAML compatibility) -> GVI-015 (docs, logging, changelog)
              ├── GVI-020 (GUI spike & overhaul)
              ├── GVI-021 (provenance-preserving VCF exporter)
              ├── GVI-022 (pandas accessor / query-string / extraction review)
              └── GVI-023 (Docker/PyPI/Bioconda + seq-tools comparison)
```
