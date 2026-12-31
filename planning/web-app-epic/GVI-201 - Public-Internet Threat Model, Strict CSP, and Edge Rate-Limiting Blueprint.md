# GVI-201: Public-Internet Threat Model, Strict CSP, and Edge Rate-Limiting Blueprint

- **Status:** Ready
- **Parent:** [GVI-200 - Public-Internet-Safe Local-First Web App Epic](GVI-200%20-%20Public-Internet-Safe%20Local-First%20Web%20App%20Epic.md)
- **Blocks:** `GVI-206`, `GVI-208`

## Motivation and expected outcome

Even a zero-backend static web app exposed on the public Internet faces concrete threats: XSS via untrusted VCF/SnpEff/YAML content, spreadsheet formula injection in exported reports, ReDoS or zip-bomb denial of service against a user's browser tab, supply-chain tampering, and CDN bandwidth/request-flooding abuse.

This ticket defines and ships concrete security controls, HTTP response headers, and edge rate-limiting blueprints before public deployment.

## Threat model & mandatory controls

1. **Data exfiltration / privacy:** Enforce `connect-src 'none'` in HTTP `Content-Security-Policy` headers and self-host every script, stylesheet, font, and icon so zero user genomic bytes ever leave the browser.
2. **XSS & framing:** Enforce `default-src 'self'; script-src 'self' 'wasm-unsafe-eval'; style-src 'self' 'unsafe-inline'; worker-src 'self'; connect-src 'none'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'`, plus `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`, and strict `Permissions-Policy`. Never render raw HTML (`dangerouslySetInnerHTML`) from VCF/SnpEff/YAML strings.
3. **Spreadsheet formula injection:** Neutralize leading `=`, `+`, `-`, `@`, `\t`, `\r` in CSV/TSV exports and write explicit literal string values in ExcelJS cells.
4. **ReDoS & untrusted expression safety:** Evaluate filter `expr:` rules via a restricted recursive-descent AST evaluator (zero `eval`/`new Function`), enforce regex length/complexity limits on `matches` and custom `gene_id_pattern`, and isolate all execution inside a killable Web Worker.
5. **Zip-bomb & memory exhaustion:** Cap compressed input size, decompressed `.vcf.gz` / `.xlsx` bytes, total variant rows, and per-record `alts × samples` expansion inside the Worker.
6. **Edge rate limiting & DDoS resilience:** Provide production Cloudflare Pages `_headers` + Cloudflare WAF/Rate Limiting rules (per-IP request rate caps on static entry routes + immutable long-lived asset caching) and an equivalent self-hosted Nginx `limit_req_zone` configuration.

## Acceptance criteria

- [ ] Deployment security configs committed under `web/public/_headers` and `web/deploy/` (Cloudflare WAF/rate-limit ruleset + Nginx rate-limited static config).
- [ ] Security unit tests verify formula-injection neutralization, unsafe `expr:` rejection, regex length caps, and zip-bomb/row-limit rejection.
- [ ] `package-lock.json` committed with pinned dependencies and zero external CDN runtime script/font dependencies.

## Validation and delivery

- Static inspection of built `web/dist/index.html` confirming zero third-party script/font URLs and clean security test pass.
