---
name: review-change
description: Review a pull request, branch, or local change for correctness, contract compatibility, safety, validation, and useful simplification. Report findings without editing unless implementation is separately requested.
---

# Review a Change

## Load relevant context

Read [AGENTS.md](../../../AGENTS.md),
[Python and validation](../../rules/python-and-validation.md), and
[testing charter](../../rules/testing-charter.md) as applicable, then read the
touched implementation, tests, package configuration, and nearby README sections.
Follow consumers across module or package boundaries when the change affects
their contracts.

## Establish the review boundary

- Identify the intended outcome, base/head revisions, and working-tree state.
- Review the complete relevant diff, not only the latest commit. For a PR, use
  its actual base and head; for a branch, inspect from its merge base. Confirm
  remote ref freshness or state that the review used local refs.
- Check whether a PR is stacked on another feature branch (`base.ref` != default
  branch) and note merge-order or rebase implications.
- Distinguish intentional behavior changes from behavior meant to be preserved.
  Verify claims against tests and callers rather than treating the PR description
  as proof.

## Review checklist

1. **Correctness and scope:** Does the implementation deliver the intended
   outcome? Are failure paths, cleanup, partial initialization, and retries
   coherent? Are unrelated edits or speculative abstractions obscuring the
   change?
2. **Compatibility:** Trace public imports, configuration, wire models, route
   operation IDs, generated clients, schemas, artifact identities, and
   persistence migrations where applicable. For numerical or domain code, check
   units, parity, tolerances, defaults, and downstream consumers.
3. **Operational safety:** Inspect imports, constructors, discovery, fixtures,
   external calls, database targets, and destructive commands. An abort request,
   timeout, or closed transport does not by itself prove a safe end state.
4. **Evidence:** Do tests demonstrate the claimed behavior, including meaningful
   failure cases and boundary conditions? Distinguish characterization tests from
   independent correctness checks, and separate lint, type-check, mocked,
   integration, and live evidence.
5. **Cleanup value:** What concrete burden disappears for the next contributor?
   Fewer hidden dependencies, special cases, duplicated logic, or manual steps
   are meaningful improvements; smaller files alone are not.
6. **Comments and documentation:** Do comments and docs describe current behavior
   at the right level for a reader who has not seen this diff? Flag change-local
   narration, redundant comments, and stale caveats while retaining explanations
   of non-obvious constraints and operational warnings.

## Report without silently repairing

- Write in peer-reviewer tone: direct, conversational full sentences focused on
  defects, risks, and tradeoffs; skip patronizing praise or lecturing on basics.
- Order actionable findings by severity. Provide file/line evidence, the concrete
  failure scenario or compatibility impact, and a suggested fix or verification
  step.
- Separate confirmed defects from evidence-backed risks and open questions. Do
  not present an unexecuted hypothesis as a reproduced failure or a style
  preference as a bug.
- State the reviewed revisions/scope, exact checks run and their results, and
  checks not run. If there are no findings, say so without claiming untested
  behavior is verified.
- Review-only performs no edits, formatting fixes, commits, issue creation, or
  external posts. An explicitly read-only request also excludes write-producing
  checks, dependency installation, and code generation; inspect source instead.
  Suggest follow-ups separately and execute them only when requested.
