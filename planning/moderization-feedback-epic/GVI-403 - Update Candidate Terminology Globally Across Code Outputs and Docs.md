# GVI-403: Update Candidate Terminology Globally Across Code, Outputs, and Docs

- **Status:** In Progress
- **Parent:** [GVI-400](./GVI-400%20-%20Modernization%20Feedback%20and%20v0.3.0%20Release%20Epic.md)
- **Relates to:** [notes.txt](./notes.txt)

## Motivation and expected outcome

Replace legacy internal terms `"Candidate: Gene"` and `"Candidate: Positional"` with clearer forward-genetics terminology across column headers, summary tabs, VCF categories, Web UI labels/tooltips, and documentation:
- `Candidate: Gene` → **`Candidate Enriched Allele`**
- `Candidate: Positional` → **`Candidate Functional Sibling/Clone`** (column header & UI label), with Excel worksheet tab name **`Cand. Functional Sibling_Clone`** (30 chars, respecting Excel's 31-character tab limit without mid-word truncation).
- README summary phrasing updated from `"highlights sibling positional hits and across-pool candidate genes,"` to `"highlights siblings/clones and enriched alleles,"`.

> **Follow-up note (from `notes.txt`):** Ask Bonnie whether `"functional clone"` needs an explanatory asterisk/footnote in downstream publications or UI copy.

## Acceptance criteria

- Internal programmatic column keys (`cand_pos`, `cand_gene`, `cand_gene_hom_ratio`) and numeric VCF INFO keys (`GVI_CAND_POS`, `GVI_CAND_GENE`) remain unchanged so legacy YAML filter rules and downstream scripts keep working.
- Display titles in `src/gvi/columns.py` and `web/src/engine/columns.ts` updated to `"Candidate Functional Sibling/Clone"` and `"Candidate Enriched Allele"`.
- Excel sheet sanitizer in both `XlsxExporter` and `web/src/engine/xlsxExporter.ts` maps `"Candidate Functional Sibling/Clone"` cleanly to `"Cand. Functional Sibling_Clone"` (30 chars) while preserving `"Candidate Enriched Allele"` (25 chars).
- VCF `GVI_CATEGORY` tokens and header descriptions updated consistently in Python and TypeScript (`Candidate_Functional_Sibling_Clone`, `Candidate_Enriched_Allele`).
- Web UI (`OutputNavigator`, `GuidedTourModal`, `FilterBuilder`, `demoDatasets`) and `README.md` updated to the new terminology and fixed analysis rules.
- Golden snapshots regenerated (`tests/oracle_capture.py`) and verified cell-for-cell across Python and TypeScript.

## Validation and delivery

- `uv run pytest -m "not gui"` and `cd web && npm test`.
