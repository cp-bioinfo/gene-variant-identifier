# GVI-404: Web UI Citation Footer and Genes of Interest UX Improvements

- **Status:** In Progress
- **Parent:** [GVI-400](./GVI-400%20-%20Modernization%20Feedback%20and%20v0.3.0%20Release%20Epic.md)
- **Relates to:** [notes.txt](./notes.txt)

## Motivation and expected outcome

Improve usability and academic attribution in the browser PWA and offline macOS app based on lab feedback:
1. Display release-version-specific citation info persistently at the bottom of every page, with one-click Copy Citation and Copy BibTeX actions.
2. Simplify the Genes of Interest list-name placeholder from `"New pathway / list name"` to `"List name"`.
3. Expand `GENE_ID_PRESETS` to cover mouse and other major model-organism gene ID formats (`ENSMUSG`, `MGI:`, Ensembl `ENS*G`, Human HGNC, *Drosophila* `FBgn`, *C. elegans* `WBGene`, Yeast systematic names, Zebrafish `ZDB-GENE`).
4. Clarify the `Organism Gene ID Pattern` InfoTip by appending `", or for species not listed"` after `"to accept all gene names"`.

## Acceptance criteria

- `web/vite.config.ts` injects `__APP_VERSION__` from `web/package.json` and updates the built `sw.js` cache name from the same version source.
- Persistent bottom footer renders on all four tabs (`Pools & Files`, `Filters & Columns`, `Genes of Interest`, `Output Navigator`) showing the active release version, release tag link, and copyable plain-text + BibTeX citations.
- `FlaggedGenesManager.tsx` uses placeholder `"List name"`, updated InfoTip text containing `"to accept all gene names, or for species not listed"`, and expanded linear-time regex presets in `web/src/engine/columns.ts`.
- Vitest tests verify all `GENE_ID_PRESETS` regexes (positive & negative cases) and release-version citation formatting.

## Validation and delivery

- `cd web && npm run typecheck && npm test && npm run build`.
