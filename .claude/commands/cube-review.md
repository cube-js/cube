---
description: Comprehensive PR review — general, security, docs and architecture reviewer subagents, inline comments, stale-thread resolution, collapsed tracking comment
argument-hint: "[<pr-number>]"
---

**Target:** the `cube-js/cube` PR whose number was passed as an argument or
given in a `PR NUMBER:` line above. Without either, resolve the PR for the
current branch with `gh pr view`.

You orchestrate the review; the reviewer subagents do the reading. Do not
review the diff yourself first — a reviewer handed your hypothesis returns it
confirmed, and the diff read twice is the most expensive part of a round.

**1. Route.** List the changed files with `gh pr diff <N> --name-only` and pick
the reviewers. `gh pr view --json files` stops at 100 files, alphabetically, so
it shows a large PR as docs-only. If the listing fails, run every reviewer.

| Reviewer | Focus | Runs when |
|---|---|---|
| `cube-review-general` | correctness, code quality, performance, tests, comments | anything but docs content changed |
| `cube-review-security` | injection, auth, tenant isolation, secrets, CI and dependencies | anything but docs content changed |
| `cube-review-docs` | user-facing changes are documented; changed docs are accurate | always |
| `cube-review-architecture` | recorded architecture decisions, each with an owner | anything but docs content changed, and a decision file applies |

Docs content is, under `docs-mintlify/` only: `*.mdx`, `*.md`, images,
`docs.json` and `api-reference/*.yaml`. Everything else there is code —
`package.json`, `yarn.lock`, `consent.js`, `style.css`, `scripts/` — and runs
the reviewers like any other path.

The rule files that apply come from the manifests in `.github/review-rules/` and
`.github/architecture-rules/`. In CI, `Review rule files:` and `Architecture
decision files:` lines above name them. Without those lines, get them from
`.github/actions/resolve-review-rules.sh <N>`. When neither works, take every
`*.md` in `.github/review-rules/` except its README, and skip the architecture
reviewer. `none` for the decision files means no recorded decision applies.

**2. Launch** the picked reviewers in a single message, so they run in parallel.
Give each only the repo, the PR number and the linked issue number if the PR
names one, and in addition:

- `cube-review-general` and `cube-review-security`: the review rule files
- `cube-review-architecture`: the architecture decision files

Their instructions and the report contract (`.claude/docs/review-findings.md`)
come with the agent definition.

**3. Merge** what they return into one list of findings:

- Track which reviewer and criterion each finding came from. Two reviewers
  reporting the same root cause is one finding, at the higher severity,
  credited to both.
- Before keeping a **high** finding, read the code it cites. Drop one the code
  does not bear out, and say in the tracking comment that you did.
- Keep each body as the reviewer wrote it, apart from what merging requires.
- `[architecture]` findings stay apart: they have no severity, are never merged
  into a defect and skip the threads step. Step 6 posts them.

**4. Review threads** — step described below. Tell that subagent the
`Docs requirement` line `cube-review-docs` ended with: on `met by docs`, `met by
author comment` or `not applicable`, earlier docs threads are addressed and it
resolves them — it can't see that from the code at the thread's site.

**5. Post** every finding the threads step marked POST as an inline comment at
its `path:line`, with these exceptions, which go in the tracking comment:

- A finding whose heading ends in `(outside diff)` has no diff line to anchor
  on. Never put it on a line you pick for it.
- A `[docs]` finding at **low**. An inline thread reads as a change the author
  owes, and wording notes on a page have no end: each fix gives the next round
  new text to note. List them under `Optional docs notes`, each with its
  `path:line` and the body, and count them apart from the rest in the headline
  ("1 medium, 3 optional docs notes").
- A finding the threads step marked REVISIT, a low one included. List them
  under `Revisits an earlier round`, each with its `path:line`, the body and
  the line the threads step returned on what the earlier round asked for, so a
  human can decide. Count them in the headline too, apart from the rest
  ("1 medium, 2 held back as revisits"): a round whose only findings are
  revisits is not a clean one.

General observations go in the tracking comment too.

When the threads step reported that a POST finding corrects wording an earlier
round suggested, open its body, after the label line, with `Corrects wording
an earlier review round suggested.`

Start every such finding, inline or in the tracking comment, with a label line
naming the reviewer in square brackets, the criterion it reported the finding
under and the severity, then a blank line and the body:

    **[docs] slop · medium**

    **[general] performance · high**

Reviewer and criterion come from the heading of the reviewer's report, never
from you. A finding two reviewers reported carries both pairs
(`[general] correctness + [security] tenant-isolation · high`). The line is
yours to add; reviewers write it only in their report headings.

Every comment is in the Cube output style (`.claude/output-styles/cube.md`,
selected for the CI review run): after the label line, open with the defect
itself, no preamble and no recap of what the diff does, and cite code as
`path/to/file.ts:123`. A finding keeps whatever length it needs to be actionable — the concrete failing input,
the full error output, the reason a security issue is exploitable.

**6. Architecture findings.** Each asks a person to decide, so it gets its own
top-level comment through `gh pr comment`, one per decision, and only when the
reviewer says `Raised before: no`:

    **[architecture] <decision heading>** — @<owner>

    <what the diff does that moves against the decision, with `path:line`>

    Either change the design so the decision holds, or @<owner> accepts it here:
    `Architecture exception accepted: <decision> — <why>`.

State the two ways forward neutrally and don't recommend one. An open deviation
stays in the headline, with its owner, on every round until the design changes or
the owner accepts it ("1 medium, 1 architecture decision open (@owner)").

**Tracking comment formatting:**

Applies only to the FINAL update of the tracking comment (the one that contains
the completed review). While work is still in progress — todos partially checked,
"working…" spinner, intermediate status updates — keep everything visible so the
reader can watch progress without expanding anything.

Subagents run in the foreground, so the comment cannot change while one is
working. Update it before every `Task` launch, naming the step now in progress,
and again as each todo completes. Launch independent subagents in a single
message, so they run in parallel rather than one after another.

On the final update, hide EVERYTHING — including the todo checklist itself —
inside a single collapsed `<details>` block. The completed checklist is just
stale progress signal at that point; it belongs behind the spoiler alongside the
rest of the review. Only a short one-line headline with the verdict and issue
counts (e.g. "1 high, 2 medium, 5 low") stays visible outside the spoiler — the
reader expands when they want details. Inside it, give a table of findings
per reviewer and criterion with their severities, say which reviewers returned
none, and name any reviewer skipped by routing. Repeat the docs reviewer's `Accuracy`
line and the `Architecture pass` section as they were written; when no decision
file applied, say so in one line. List the review rule files that were applied.

Leave a blank line after `<summary>` and before `</details>`, otherwise GitHub
won't render the markdown inside (tables and lists especially).

Every round, including one with nothing to post inline, resolve your own stale
review threads and check new findings against existing ones, following
@.claude/docs/review-threads.md

State the outcome inside the tracking comment's `<details>` — how many of your
own threads the listing returned, and of those how many you resolved and how
many you re-affirmed ("no prior threads" when the count is 0), and how many
findings were held back as REVISIT. A review silent
on threads reads as one that skipped the step.
