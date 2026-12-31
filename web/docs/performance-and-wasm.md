# Browser Performance Tiers & WASM Upgrade Seam (`GVI-209`)

## Measured Baseline (Pure TypeScript + Web Worker)

Verified in `web/src/engine/__tests__/securityAndBenchmark.test.ts` on Node 26 / V8:

- **50,000 synthetic variants across 4 pools / 8 samples** (parse + filter + multi-pool analysis + pivoting + summary sheets): **~665 ms** (~75,000 variants/sec).
- **UI rendering:** `@tanstack/react-table` v8 + `@tanstack/react-virtual` renders only visible viewport rows (~25 DOM rows regardless of whether the sheet has 500 or 100,000 variants).

## Scale Tiers & When to Introduce WASM

| Cohort Scale | Recommended Engine | Notes |
|---|---|---|
| **≤ 250k variant rows (<50 MB uncompressed)** | **Current Pure TypeScript + Web Worker (`web/src/engine/`)** | Zero multi-MB WASM download, sub-second parse/analysis, 60fps virtualized grid. |
| **250k – 1M variant rows (50–250 MB)** | **Rust/WASM (`noodles-vcf` + string interning)** behind `analysisWorker.ts` | Replaces `vcfParser.ts` / `analysis.ts` inside the same Worker message protocol (`WorkerRequest` / `WorkerResponse`); export large tables as streaming CSV/VCF (Excel degrades >200k rows). |
| **> 1M rows or multi-GB `.bcf`** | **DuckDB-WASM (OPFS-backed)** or Python CLI / localhost launcher (`GVI-107`) | Requires `COOP`/`COEP` headers for threaded WASM; Python CLI + `pysam` remains the gold standard for multi-GB cohort streaming. |
