# Gene Variant Identifier — Local-First Web App & Offline macOS PWA

A zero-backend browser workspace and offline macOS app for Gene Variant Identifier—run multi-pool SnpEff and VCF/BGZF comparisons locally with zero file upload.

## Quickstart

```bash
npm ci --ignore-scripts
npm run dev       # Vite dev server (http://localhost:5173)
npm run typecheck # TypeScript strict check
npm test          # Vitest: engine, security guardrails, and 50k-row benchmark
npm run build     # Production static PWA bundle in dist/ (injects hashed assets into dist/sw.js)
npm run test:e2e  # Playwright browser E2E suite against built preview bundle
```

## Installing as a standalone macOS app ($0/yr, zero Gatekeeper quarantine)

1. Open the hosted static deployment (or `npm run preview`) in **Safari on macOS 14+**.
2. Choose **File → Add to Dock…** and confirm.
3. GVI launches as a standalone offline desktop application backed by Origin Private File System (OPFS) persistence and pre-cached Web Worker assets.

For multi-GB cohorts or binary `.bcf` files, pair with the optional Python localhost bridge (`gvi-serve /path/to/workspace`).

## Public-Internet security & static deployment

Anyone (or any lab/fork) can self-host `web/dist/` as a zero-backend static site with zero server-side genomic compute or storage:

- **GitHub Pages (automatic on `main` + manual trigger):** [.github/workflows/deploy-web.yml](../.github/workflows/deploy-web.yml) builds and publishes `web/dist/` with strict `<meta http-equiv="Content-Security-Policy" ... connect-src 'none'>` enforcement to `https://<owner>.github.io/<repo>/` (live for this repo at [cp-bioinfo.github.io/gene-variant-identifier](https://cp-bioinfo.github.io/gene-variant-identifier/)).
- **Cloudflare Pages / Nginx:** Reference edge WAF and rate-limiting configs live in [deploy/cloudflare-waf-rate-limit.md](deploy/cloudflare-waf-rate-limit.md) and [deploy/nginx-static.conf](deploy/nginx-static.conf).
- **Zero data egress:** [public/_headers](public/_headers) sets `Content-Security-Policy: ... connect-src 'none'` on application routes (with `! Content-Security-Policy` overriding `/sw.js` to `connect-src 'self'` solely for same-origin static cache updates). The optional `gvi-serve` localhost bridge stays completely dormant on non-loopback hosts.
- **Untrusted-input guardrails:** 4 KiB chunked zip-bomb caps (`safeGunzip` and `assertSafeZipArchive`), structural ReDoS rejection (`compileSafeRegex`), YAML alias-expansion caps (`assertSafeYamlText`), `Map`/`Object.hasOwn` prototype guards, formula-injection neutralization, and RFC 1952/SAMv1 BGZF `.vcf.gz` export (`bgzf.ts`).
- **Performance & WASM seam:** See [docs/performance-and-wasm.md](docs/performance-and-wasm.md).
