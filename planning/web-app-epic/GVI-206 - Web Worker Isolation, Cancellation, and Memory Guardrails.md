# GVI-206: Web Worker Isolation, Cancellation, and Memory Guardrails

- **Status:** Ready
- **Parent:** [GVI-200 - Public-Internet-Safe Local-First Web App Epic](GVI-200%20-%20Public-Internet-Safe%20Local-First%20Web%20App%20Epic.md)
- **Blocked by:** [GVI-201](GVI-201%20-%20Public-Internet%20Threat%20Model,%20Strict%20CSP,%20and%20Edge%20Rate-Limiting%20Blueprint.md), [GVI-204](GVI-204%20-%20Multi-Pool%20Analysis%20Engine%20and%20Cross-Language%20Golden%20Parity%20Harness.md)
- **Blocks:** [GVI-207](GVI-207%20-%20GUI-First%20React%20and%20TypeScript%20App%20for%20Config,%20Flagged%20Genes,%20and%20Output%20Navigator.md)

## Motivation and expected outcome

Parsing multi-megabyte VCF/SnpEff files, running regex filters, pivoting multi-pool tables, and writing Excel buffers on the browser main thread would freeze scrolling and make cancellation impossible. Moving all compute into a dedicated Web Worker with hard memory/expansion guardrails keeps the UI responsive at 60fps and protects against malformed or zip-bombed uploads.

## Acceptance criteria

- [ ] Guardrail constants & validators (`limits.ts`) enforcing configurable defaults:
  - Max single compressed file size (e.g., 100 MB) and max decompressed bytes (e.g., 250 MB — catches BGZF/.xlsx zip bombs).
  - Max total variant rows (e.g., 500,000 rows) and max per-record `alts × samples` expansion (e.g., 10,000).
- [ ] Dedicated Web Worker (`analysisWorker.ts`) executing parse → filter (with audit stats) → multi-pool analysis → export buffer generation, posting typed progress events (`pct`, `stage`) back to the main thread.
- [ ] Typed client wrapper (`workerClient.ts`) supporting instant cancellation via `worker.terminate()` and clean Worker recreation for subsequent runs.

## Validation and delivery

- Unit tests proving zip-bomb decompressed byte limit, row-count cap, and `alts × samples` expansion cap fail cleanly with actionable errors.
