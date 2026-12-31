---
trigger: model_decision
description: Read when drafting, scoping, prioritizing, tracking, reviewing, or merging issues, tasks, specs, or pull requests across GitHub Issues, Trello, or plain Markdown trackers.
---

# Lightweight SDLC and Work Tracking

Tracker-agnostic workflow guidance designed to work equally well with GitHub
Issues, Trello boards, or plain Markdown task files.

## Tracking work proportionally

- Track work in an issue tracker when it helps coordination, handoffs, or
  visibility. Skip ticket overhead for quick fixes, chores, and solo tasks.
- When a PR corresponds to a tracked item, reference its ID or full URL in the
  PR title, body, or branch name. In shared channels or docs, prefer full URLs
  over bare `#N` or local keys.

### Readiness states

Keep workflow states minimal:

- **Backlog:** captured ideas and queued items awaiting clarification or priority.
  Not ready to start merely because an owner is listed.
- **Ready / Selected:** expected outcome, acceptance criteria, and completion
  boundary are clear enough to implement.
- **In Progress:** active implementation, review, or delivery.
- **Done:** delivered and verified with linked evidence (or closed as
  **Won't Do** with a brief reason).

### Spec check before starting larger work

Before starting work expected to take more than about a day, confirm three things:

1. What problem was observed, and by whom?
2. What observable outcome proves the work is done?
3. Which constraints are justified, and which design choices stay with the owner?

## Writing self-contained specs and issues

- Treat the issue description as the current specification: someone outside the
  chat should be able to complete the work from the description and its links.
  Keep discussion in comments, and fold settled requirements back into the
  description.
- Keep operational specifics out of broadly visible trackers, PRs, and commits:
  hostnames, IP addresses, accounts, credentials, machine paths, and unmitigated
  vulnerability details. Describe the goal instead.
- Match detail to risk (a few sentences for small tasks). For substantial work,
  use this skeleton and omit **Anti-Goals** when not needed:

```markdown
## Motivation and expected outcome
What problem exists, who experiences it, and what should improve?

## Acceptance criteria
- Observable conditions that demonstrate success.

## Validation and delivery
How will we check the result, and what evidence will we retain?
What must be merged, published, deployed, or handed over to finish?
Name the target environment or audience where relevant.

## Anti-Goals
Relevant scope exclusions, if needed.
```

- Set the completion boundary to match the deliverable (merged PR with passing
  CI for a code-only change; running and verified in the target environment for
  a service or deployment change).
- Track dependencies explicitly: distinguish **blocks** (prerequisites) from
  **relates to** (coordination).

### Sizing work (optional)

When estimating effort, measure attention required from start to finish —
decisions, review rounds, verification, coordination, and unknowns — rather than
raw coding time. If an item is too large or uncertain to size cleanly, split it
or run a timeboxed spike first.

## Reviewing and merging pull requests

- Keep PRs focused, tested, and CI-green.
- Required CI checks are the baseline merge gate. Request a second pair of eyes
  by judgment for high-blast-radius changes: authentication, production schema or
  migrations, IAM/infrastructure/deploys, shared wire contracts, or any change
  where another perspective reduces risk.
- Visually sanity-check UI changes before merging; run a deeper UX pass when the
  change warrants it.
- Submit all review comments on a PR as a single review rather than scattered
  standalone comments so the author can address them together.
- **Peer-reviewer tone:** write as a peer. Skip patronizing praise ("thanks for
  the work", "nice job") and do not lecture on concepts the author already knows.
  Use concise, conversational full sentences focused on defects, risks, and
  tradeoffs.

## Security posture

- Apply strict review and verification to externally reachable surfaces, auth,
  credentials/IAM, production data integrity, production deployments, and devices
  on untrusted networks.
- Keep controls proportionate on internal parsers, scripts, tests, and local
  tooling; prefer platform-native controls over bespoke ones and confirm each
  control addresses a plausible attack path.
