# GVI-107: Power-User Localhost Launcher (`uvx` / Homebrew) for Multi-GB Cohorts and BCF

- **Status:** Implemented (`src/gvi/server.py`, `gvi-serve`, `tests/test_server.py`, `packaging/homebrew/gene-variant-identifier.rb`)
- **Parent:** [GVI-100 - GUI-First Experience and macOS Easy-Install Epic](GVI-100%20-%20GUI-First%20Experience%20and%20macOS%20Easy-Install%20Epic.md)
- **Blocked by:** [GVI-101](GVI-101%20-%20macOS%20Easy-Install%20ADR%20and%20Zero-Notarization%20Distribution.md), [GVI-106](GVI-106%20-%20Multi-Format%20Local%20Export%20Center%20with%20Formula%20Safety.md)

## Motivation and expected outcome

While the offline TypeScript/PWA app (`GVI-100` / `GVI-200`) handles typical EMS/mutant pool cohorts (<250k variants) with zero installation friction, power users occasionally work with multi-GB `.vcf.gz`/`.bcf` cohorts, legacy `.xls` files, or direct in-place filesystem workflows on macOS/Linux.

An optional CLI launcher (`uvx --from gene-variant-identifier gvi-serve` or a Homebrew formula) can serve the identical web UI locally on `127.0.0.1` backed by Python `gvi` / `pysam`—still requiring $0 Apple Developer fees and avoiding `.app` Cask Gatekeeper quarantine.

## Security constraints (mandatory for localhost bridge)

- Bind strictly to `127.0.0.1` on an ephemeral OS-assigned port (`port=0`); never bind `0.0.0.0` by default.
- Require a cryptographically random per-session bearer token passed via URL fragment/header on all API requests.
- Enforce strict `Host` and `Origin` header validation to prevent DNS rebinding and cross-site request forgery from other open browser tabs.
- Restrict filesystem reads/writes to the explicitly authorized workspace root directory (prevent path traversal).

## Acceptance criteria

- [x] `gvi-serve` command (`src/gvi/server.py`) serving the built static UI bundle alongside a token-authenticated localhost API backed by `gvi` / `pysam` (supports `.xlsx`, `.vcf`, `.vcf.gz`, `.bcf`) with zero extra server dependencies.
- [x] Security tests (`tests/test_server.py`) proving requests missing the session token, with a mismatched `Origin`/`Host`, or attempting path traversal outside the authorized workspace root are rejected with `401`/`403`.
- [x] Homebrew formula draft (`packaging/homebrew/gene-variant-identifier.rb`).

## Validation and delivery

- Automated API security & integration tests against the in-process ASGI app (`httpx.ASGITransport`).
- Keep strictly optional so core CLI and static PWA require zero server dependencies.
