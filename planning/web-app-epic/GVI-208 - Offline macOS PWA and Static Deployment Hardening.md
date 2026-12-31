# GVI-208: Offline macOS PWA and Static Deployment Hardening

- **Status:** Ready
- **Parent:** [GVI-200 - Public-Internet-Safe Local-First Web App Epic](GVI-200%20-%20Public-Internet-Safe%20Local-First%20Web%20App%20Epic.md)
- **Implements:** [GVI-101](../gui-first-epic/GVI-101%20-%20macOS%20Easy-Install%20ADR%20and%20Zero-Notarization%20Distribution.md)
- **Blocked by:** [GVI-201](GVI-201%20-%20Public-Internet%20Threat%20Model,%20Strict%20CSP,%20and%20Edge%20Rate-Limiting%20Blueprint.md), [GVI-207](GVI-207%20-%20GUI-First%20React%20and%20TypeScript%20App%20for%20Config,%20Flagged%20Genes,%20and%20Output%20Navigator.md)

## Motivation and expected outcome

Make the local-first web app installable on macOS with two clicks (**Safari → File → Add to Dock** or **Chrome → Install App**) at $0/yr with zero Gatekeeper warnings, full offline execution via Service Worker, persistent local OPFS workspace storage, and hardened static-host security headers ready for Cloudflare Pages, Netlify, GitHub Pages, or self-hosted Nginx.

## Acceptance criteria

- [ ] `web/public/manifest.webmanifest`, self-hosted vector app icon (`web/public/icon.svg`), macOS Apple Web App `<meta>` tags, and cache-first offline Service Worker (`web/public/sw.js`).
- [ ] OPFS workspace storage module (`web/src/storage/workspaceStorage.ts`) requesting `navigator.storage.persist()` with clean fallback to `localStorage` in restricted contexts.
- [ ] Static security headers (`web/public/_headers`), Cloudflare edge WAF/rate-limit blueprint (`web/deploy/cloudflare-waf-rate-limit.md`), and Nginx rate-limited static config (`web/deploy/nginx-static.conf`).
- [ ] CI workflow updated to run `npm ci`, `tsc --noEmit`, `vitest`, and `npm run build` on `web/`.

## Validation and delivery

- Automated check verifying `web/dist/` contains `manifest.webmanifest`, `sw.js`, `_headers`, `icon.svg`, and zero external `http://`/`https://` runtime script/font references.
