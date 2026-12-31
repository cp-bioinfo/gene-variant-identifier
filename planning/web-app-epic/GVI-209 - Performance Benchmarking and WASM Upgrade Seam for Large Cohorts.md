# GVI-209: Performance Benchmarking and WASM Upgrade Seam for Large Cohorts

- **Status:** Ready
- **Parent:** [GVI-200 - Public-Internet-Safe Local-First Web App Epic](GVI-200%20-%20Public-Internet-Safe%20Local-First%20Web%20App%20Epic.md)
- **Blocked by:** [GVI-204](GVI-204%20-%20Multi-Pool%20Analysis%20Engine%20and%20Cross-Language%20Golden%20Parity%20Harness.md)

## Motivation and expected outcome

Establish empirical performance measurements for the pure TypeScript engine at realistic genetic cohort scales (10k–100k+ variants) and define a clean adapter interface so a future Rust/WASM (`noodles-vcf`) or DuckDB-WASM backend can drop in behind the Web Worker without touching any UI code if cohorts exceed 250k–1M rows.

## Acceptance criteria

- [ ] Reproducible benchmark test/script (`web/src/engine/__tests__/benchmark.test.ts`) measuring end-to-end parse + filter + multi-pool analysis latency on synthetic 50,000-variant multi-pool data.
- [ ] Documented performance tiers and WASM upgrade seam (`web/docs/performance-and-wasm.md`):
  - **≤ 250k variants:** Pure TS + Web Worker + TanStack Virtual (zero multi-MB WASM payload, fast cold start).
  - **250k–1M variants:** Streaming Rust/WASM (`noodles` + linear-memory string interning) + CSV/VCF export.
  - **> 1M variants / `.bcf`:** DuckDB-WASM (OPFS-backed) or optional Python localhost launcher (`GVI-107`).

## Validation and delivery

- Benchmark test passes comfortably within budget (50k variants analyzed in < 5s in Node/Vitest) and reports observed throughput cleanly.
