# GVI-101: macOS Easy-Install ADR and Zero-Notarization Distribution

- **Status:** Ready
- **Parent:** [GVI-100 - GUI-First Experience and macOS Easy-Install Epic](GVI-100%20-%20GUI-First%20Experience%20and%20macOS%20Easy-Install%20Epic.md)
- **Blocks:** `GVI-102`, `GVI-103`, `GVI-104`, `GVI-105`, `GVI-106`, `GVI-107`

## Motivation and expected outcome

Traditional macOS desktop packaging (`.app`/`.dmg` via PyInstaller, Briefcase, Electron, or Tauri) requires a $99/year Apple Developer Program membership, Developer ID signing keys, and Apple notarization pipelines—otherwise macOS Sequoia (15+) blocks launch outright without terminal `xattr -cr` or System Settings overrides.

This ticket locks in the zero-cost, zero-Gatekeeper distribution strategy so users can install Gene Variant Identifier on macOS in two clicks while keeping one shared frontend codebase across both desktop-like macOS usage (`GVI-100`) and public web hosting (`GVI-200`).

## Decision summary

| Approach | Apple Fee | Gatekeeper Friction | Safari & Chrome Support | Decision |
|---|---|---|---|---|
| **Offline PWA ("Add to Dock" on macOS 14+)** | $0/yr | None | Full (OPFS + `<input webkitdirectory>` + drag-drop) | **Selected Primary** |
| **`uvx` / Homebrew CLI localhost launcher** | $0/yr | None (CLI formula avoids `.app` Cask quarantine) | Full (local browser tab) | **Selected Optional Power-User (`GVI-107`)** |
| **Unsigned Tauri v2 / PyInstaller `.dmg`** | $0/yr (or $99/yr notarized) | Hard Gatekeeper block on macOS 15+ without notarization | N/A | **Deferred** unless Apple Dev ID budget is approved |

## Acceptance criteria

- [ ] PWA metadata configured for macOS Safari "Add to Dock" and Chromium installability: `manifest.webmanifest`, `apple-mobile-web-app-capable`, `apple-mobile-web-app-title`, self-hosted SVG/PNG icons, and `theme-color`.
- [ ] Offline-first Service Worker caches all static app-shell assets cleanly so an installed Dock app launches and runs completely offline with zero network dependency.
- [ ] Storage persistence helper requests `navigator.storage.persist()` and displays clear storage status so users are protected against WebKit's 7-day inactivity eviction heuristic.
- [ ] In-app "Install on macOS" quick guide explains Safari **File → Add to Dock** and Chrome **Install App** without requiring any terminal commands.

## Validation and delivery

- Verify Lighthouse PWA installability & offline reload in Chromium, plus Safari macOS "Add to Dock" manual checklist.
- Automated unit test verifies manifest fields and Service Worker registration guard.
