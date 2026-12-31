# Gene Variant Identifier — Local-First Web App & Offline macOS PWA

A zero-backend TypeScript, React, and Web Worker implementation of Gene Variant Identifier that executes 100% inside the user's browser with **exact cell-for-cell parity** against the repository's Python golden baselines.

## Quickstart

```bash
npm ci --ignore-scripts
npm run dev       # Vite dev server (http://localhost:5173)
npm run typecheck # TypeScript strict check
npm test          # Vitest: Python golden parity, security guardrails, 50k-row benchmark
npm run build     # Production static PWA bundle in dist/ (injects hashed assets into dist/sw.js)
npm run test:e2e  # Playwright browser E2E suite against built preview bundle
```

## Installing as a standalone macOS app ($0/yr, zero Gatekeeper quarantine)

1. Open the hosted static deployment (or `npm run preview`) in **Safari on macOS 14+**.
2. Choose **File → Add to Dock…** and confirm.
3. GVI launches as a standalone offline desktop application backed by Origin Private File System (OPFS) persistence and pre-cached Web Worker assets.

For multi-GB cohorts or binary `.bcf` files, pair with the optional Python localhost bridge (`gvi-serve /path/to/workspace`).

## Public-Internet security & static deployment

- **Zero data egress:** [public/_headers](public/_headers) sets `Content-Security-Policy: ... connect-src 'none'` on application routes (with `! Content-Security-Policy` overriding `/sw.js` to `connect-src 'self'` solely for same-origin static cache updates).
- **Edge rate limiting & WAF:** Reference deployment guides live in [deploy/cloudflare-waf-rate-limit.md](deploy/cloudflare-waf-rate-limit.md) and [deploy/nginx-static.conf](deploy/nginx-static.conf).
- **Untrusted-input guardrails:** 4 KiB chunked zip-bomb caps (`safeGunzip` and `assertSafeZipArchive`), structural ReDoS rejection (`compileSafeRegex`), YAML alias-expansion caps (`assertSafeYamlText`), `Map`/`Object.hasOwn` prototype guards, formula-injection neutralization, and RFC 1952/SAMv1 BGZF `.vcf.gz` export (`bgzf.ts`).
- **Performance & WASM seam:** See [docs/performance-and-wasm.md](docs/performance-and-wasm.md).
