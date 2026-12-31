# GVI-207: GUI-First React and TypeScript App for Config, Flagged Genes, and Output Navigator

- **Status:** Ready
- **Parent:** [GVI-200 - Public-Internet-Safe Local-First Web App Epic](GVI-200%20-%20Public-Internet-Safe%20Local-First%20Web%20App%20Epic.md)
- **Implements:** [GVI-102](../gui-first-epic/GVI-102%20-%20Pool%20Ingestion,%20Auto-Detection,%20and%20OPFS%20Workspace%20Persistence.md), [GVI-103](../gui-first-epic/GVI-103%20-%20Visual%20Filter%20Rule%20Builder%20with%20Round-Trip%20YAML%20Sync%20and%20Live%20Attrition.md), [GVI-104](../gui-first-epic/GVI-104%20-%20Genes%20of%20Interest%20Manager%20and%20Workbook%20Editor.md), [GVI-105](../gui-first-epic/GVI-105%20-%20Interactive%20Output%20Navigator%20with%20Virtualized%20Sort%20and%20Filter.md), [GVI-106](../gui-first-epic/GVI-106%20-%20Multi-Format%20Local%20Export%20Center%20with%20Formula%20Safety.md)
- **Blocked by:** [GVI-205](GVI-205%20-%20Browser%20XLSX%20and%20Provenance-Preserving%20VCF%20Exporters.md), [GVI-206](GVI-206%20-%20Web%20Worker%20Isolation,%20Cancellation,%20and%20Memory%20Guardrails.md)

## Motivation and expected outcome

Deliver the complete, refined macOS-friendly GUI-first web application inside `web/` covering every workflow step: Pool Ingestion & Demo Loader, Visual Filter Rule Builder ↔ YAML Editor with live attrition funnel, Genes of Interest Manager, virtualized Output Navigator (TanStack Table v8 + TanStack Virtual) with sort/filter/search/inspector, and Multi-Format Local Export Center.

## Acceptance criteria

- [ ] Clean navigation across focused views: **1. Pools & Files**, **2. Filter Rules & Columns**, **3. Genes of Interest**, and **4. Output Navigator** (with persistent Run/Cancel + progress indicator and zero-egress privacy badge).
- [ ] All acceptance criteria from `GVI-102` through `GVI-106` implemented with clean, accessible, responsive UI and zero external CDN calls.
- [ ] Built-in synthetic SnpEff and VCF demo datasets loadable with one click for instant exploration.
- [ ] Production Vite bundle (`npm run build`) and strict TypeScript check (`tsc --noEmit`) pass cleanly.

## Validation and delivery

- Vitest + React component/engine tests + production `npm run build` verification.
