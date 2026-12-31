---
trigger: glob
globs: "**/test_*.py, **/*_test.py, **/conftest.py, **/tests/**"
---

# Testing Charter

Read this when writing, changing, or reviewing tests. For validation commands and
environment discipline, see [Python and validation](python-and-validation.md).

## Ten core principles

1. **Test risk and contracts, not implementation steps.** Prioritize data
   integrity, safety-critical invariants, acceptance verdicts, auth/permissions,
   and cross-package wire contracts. Avoid mirroring internal helper calls,
   private attributes, or raw source-text substrings.
2. **Test through public seams at the lowest layer that catches the bug.** Put
   pure parsing, math, validation, and classification in fast millisecond unit
   tables; keep DB transactions, concurrency, and schema checks in database
   integration tests; reserve browser E2E tests for layout, styling,
   accessibility, and multi-step UI journeys.
3. **Never mock the system under test or duplicate an integration test with a
   mocked copy.** When a real database or ASGI test exercises a route end-to-end,
   do not add a monkeypatched unit clone of the same flow.
4. **Assert observable outcomes and key fields.** Verify the final verdict,
   original error after a timeout, stored bytes, returned rows, or semantic
   status class rather than adjacent internal state, tautologies, or incidental
   call counts.
5. **Prove the test can fail.** Exercise thresholds on both sides (just-pass and
   just-fail fixtures) for acceptance gates and numerical boundaries. Confirm the
   same fixture passes when the fault is removed (positive control). On critical
   paths (persistence, uploads, ingestion, auth, verdicts, lifecycle, IAM),
   temporarily break the production check to verify the new test catches it,
   restore the code, and note that check in the PR.
6. **Keep cross-package contracts honest.** Verify producer/consumer boundaries
   (CLI -> API, producer -> ingestion, generated client -> backend routes)
   against actual schemas or in-process ASGI apps rather than hand-copied mock
   dictionaries.
7. **Keep UI and visual tests in the right medium.** Do not scrape CSSOM rules,
   computed theme tokens, or hex colors in jsdom; test computed styles, contrast,
   and accessibility in a real browser. In desktop/GUI tests, prefer public
   signals, widget identifiers, and visible behavior over private attributes.
8. **Keep tests deterministic and isolated.** Inject clocks instead of patching
   the global `time` module; never use `sleep` as synchronization; bound every
   wait and thread join; witness concurrency overlap explicitly with a lock or
   entry event; keep test fixtures committed in the repository and never probe
   local workstation paths at import time.
9. **Keep coverage and discovery honest.** Never hide live production code behind
   broad coverage `omit` globs, and pin known optional-dependency import skips to
   an explicit allowlist so newly broken imports fail CI loudly.
10. **Keep skips, xfails, and tier boundaries strict.** Separate test tiers with
    explicit markers (e.g., `unit`, `integration`/`postgres`, `e2e`, `hardware`).
    Keep shared fixtures in `conftest.py` (never imported from sibling `test_*.py`
    files). Make every `skip` or `xfail` strict and linked to a tracked issue
    (`pytest.mark.xfail(strict=True, reason="<issue-ref>: ...")`).

## Parser and boundary mechanics

- **Test parsers with synthetic inputs and surgical corruption.** Construct valid
  inputs in the test, corrupt one field or member, and assert the specific
  diagnostic or error behavior.
- **Keep HTTP and subprocess boundaries clean.** Use `httpx.MockTransport` (or
  `httpx.ASGITransport` against the actual ASGI/FastAPI app) at HTTP client
  boundaries. Reserve subprocesses for process-exit, packaging, or fresh-import
  contracts.
- **Never add non-restoring import-time stubs** that mask a missing or broken
  production dependency.
