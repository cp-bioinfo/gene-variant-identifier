# GVI-200: Public-Internet-Safe Local-First Web App Epic

- **Status:** Implemented (automated parity, security, benchmark, and production build verified on `epic/local-web-app`; real-browser macOS Safari/Chromium smoke check and production edge deploy remain for owner)
- **Branch:** `epic/local-web-app` (stacked on `epic/gui-first` → `modernize` / `v0.2.0`)
- **Implements GUI UX from:** [GVI-100 - GUI-First Experience and macOS Easy-Install Epic](../gui-first-epic/GVI-100%20-%20GUI-First%20Experience%20and%20macOS%20Easy-Install%20Epic.md)

## Motivation and expected outcome

Hosting a traditional server-side genomics web application on the public Internet introduces ongoing compute/storage costs, upload abuse/DoS exposure, authentication/rate-limiting infrastructure, and sensitive biological data handling liabilities.

Executing the entire Gene Variant Identifier pipeline **100% locally inside the user's browser** (TypeScript + Web Workers + BGZF decompression + ExcelJS + TanStack Table/Virtual, hosted as immutable static assets behind a CDN/WAF) removes every server-side ingestion, storage, and compute vector—and simultaneously delivers the $0/yr, zero-Gatekeeper offline macOS PWA specified in `GVI-100`.

## Security & performance architecture

1. **Zero-egress static architecture (`GVI-201`):** Served solely as static assets with `Content-Security-Policy: default-src 'self'; script-src 'self' 'wasm-unsafe-eval'; worker-src 'self'; connect-src 'none'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'`. `connect-src 'none'` enforces at the browser level that user genomic files can never leave the device.
2. **Abuse & untrusted-input defense (`GVI-201`, `GVI-203`, `GVI-206`):**
   - Edge CDN rate limiting + WAF on static endpoints (Cloudflare / Nginx blueprints).
   - Strict client-side guardrails: compressed file limit, decompressed zip-bomb limit (BGZF `.vcf.gz` & `.xlsx` XML), max rows, max `alts × samples` expansion, and Web Worker `terminate()` cancellation.
   - Zero `eval()` / `new Function()` for filter `expr:` rules (dedicated Pratt/recursive-descent AST evaluator over allowlisted operators); regex length caps + safe linear-time timeout guardrails; CSV/XLSX formula-injection neutralization.
3. **Exact cross-language parity (`GVI-204`):** Automated Vitest golden parity tests run the TypeScript engine directly against the repository's committed `tests/fixtures/` and assert **cell-for-cell equality** against `tests/golden/snpeff_pools_details_true.json`, `snpeff_pools_details_false.json`, and `vcf_pools.json`.
4. **Performance tiering (`GVI-209`):** Pure TypeScript + Web Workers + TanStack Virtual cleanly covers typical EMS/mutant pool cohorts (up to ~100k–250k variants at 60fps with minimal bundle size). A benchmarked upgrade seam to Rust/WASM (`noodles`) or DuckDB-WASM handles >250k–1M+ variant cohorts if needed without changing UI contracts.

## Ticket index

- [x] [GVI-201: Public-Internet Threat Model, Strict CSP, and Edge Rate-Limiting Blueprint](GVI-201%20-%20Public-Internet%20Threat%20Model,%20Strict%20CSP,%20and%20Edge%20Rate-Limiting%20Blueprint.md) — **Implemented** (`web/public/_headers`, `web/deploy/cloudflare-waf-rate-limit.md`, `web/deploy/nginx-static.conf`)
- [x] [GVI-202: Local TypeScript Variant Engine for SnpEff TXT, VCF, BGZF VCF.GZ, and Provenance](GVI-202%20-%20Local%20TypeScript%20Variant%20Engine%20for%20SnpEff%20TXT,%20VCF,%20BGZF%20VCF.GZ,%20and%20Provenance.md) — **Implemented** (`web/src/engine/snpeffParser.ts`, `vcfParser.ts`, `flaggedGenes.ts`)
- [x] [GVI-203: Exact-Parity Filter Engine with AST Expr Evaluator and ReDoS Guardrails](GVI-203%20-%20Exact-Parity%20Filter%20Engine%20with%20AST%20Expr%20Evaluator%20and%20ReDoS%20Guardrails.md) — **Implemented** (`web/src/engine/filterTree.ts`, `limits.ts`)
- [x] [GVI-204: Multi-Pool Analysis Engine and Cross-Language Golden Parity Harness](GVI-204%20-%20Multi-Pool%20Analysis%20Engine%20and%20Cross-Language%20Golden%20Parity%20Harness.md) — **Implemented** (`web/src/engine/analysis.ts`, `pipeline.ts`, `goldenParity.test.ts`)
- [x] [GVI-205: Browser XLSX and Provenance-Preserving VCF Exporters](GVI-205%20-%20Browser%20XLSX%20and%20Provenance-Preserving%20VCF%20Exporters.md) — **Implemented** (`web/src/engine/xlsxExporter.ts`, `vcfExporter.ts`, `csvExporter.ts`)
- [x] [GVI-206: Web Worker Isolation, Cancellation, and Memory Guardrails](GVI-206%20-%20Web%20Worker%20Isolation,%20Cancellation,%20and%20Memory%20Guardrails.md) — **Implemented** (`web/src/worker/analysisWorker.ts`, `workerClient.ts`, `limits.ts`)
- [x] [GVI-207: GUI-First React and TypeScript App for Config, Flagged Genes, and Output Navigator](GVI-207%20-%20GUI-First%20React%20and%20TypeScript%20App%20for%20Config,%20Flagged%20Genes,%20and%20Output%20Navigator.md) — **Implemented** (`web/src/App.tsx`, `web/src/components/`, `web/src/storage/workspaceStorage.ts`, `web/src/data/demoDatasets.ts`)
- [x] [GVI-208: Offline macOS PWA and Static Deployment Hardening](GVI-208%20-%20Offline%20macOS%20PWA%20and%20Static%20Deployment%20Hardening.md) — **Implemented** (`web/public/manifest.webmanifest`, `sw.js`, `icon.svg`, `_headers`, CI `web` job)
- [x] [GVI-209: Performance Benchmarking and WASM Upgrade Seam for Large Cohorts](GVI-209%20-%20Performance%20Benchmarking%20and%20WASM%20Upgrade%20Seam%20for%20Large%20Cohorts.md) — **Implemented** (`web/docs/performance-and-wasm.md`, 50k-variant Vitest benchmark)

## Execution sequence

```text
GVI-201 (Threat model, CSP, edge rate-limiting blueprint)
  └── GVI-202 + GVI-203 + GVI-204 (TS parsers, filter AST, analysis + Python golden parity tests)
        └── GVI-205 + GVI-206 (Browser XLSX/VCF/CSV exporters + Web Worker + zip-bomb/memory guardrails)
              └── GVI-207 + GVI-208 (React/TS GUI-First App + Output Navigator + macOS Offline PWA + deploy configs)
                    └── GVI-209 (50k-row benchmark + WASM upgrade seam documentation)
```
