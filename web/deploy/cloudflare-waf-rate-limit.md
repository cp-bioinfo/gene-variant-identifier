# Edge Rate-Limiting & WAF Blueprint (Cloudflare Pages / CDN)

Because Gene Variant Identifier executes 100% client-side with `connect-src 'none'`, there are zero server ingestion, storage, or compute endpoints to exploit. Public-Internet hardening therefore focuses on protecting static delivery from bandwidth abuse and ensuring zero tampering:

## 1. Cloudflare Pages / Edge Configuration

- **Static build output:** `web/dist` (built via `npm ci --ignore-scripts && npm run build`, with `esbuild` binary explicitly audited).
- **HTTP security headers:** Automatically applied from `web/public/_headers`.
- **Rate Limiting Rule (Cloudflare WAF):**
  - Expression: `(http.request.uri.path eq "/" or http.request.uri.path eq "/index.html") and not cf.client.bot`
  - Threshold: `60 requests / 60 seconds` per IP (`cf.edge.client_ip`)
  - Action: `Managed Challenge` (or `Block` for 60s)
  - Rationale: Prevents automated scraping/flooding of HTML entry points while allowing normal browser reloads and PWA updates (`assets/*` is cached immutably at the edge for 1 year).
- **DDoS & Bot Protection:** Keep Cloudflare Managed Ruleset + HTTP DDoS Attack Protection enabled at default sensitivity.
- **Zero-egress verification:** After deploy, confirm `curl -sI https://<your-domain>/` returns `connect-src 'none'` in `Content-Security-Policy` and zero third-party script origins exist in `index.html`.
