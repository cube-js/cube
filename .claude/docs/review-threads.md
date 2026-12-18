# Review threads

Rules for handling your own prior review threads on a PR. Referenced by
`.claude/commands/cube-review.md`.

**Run this in a subagent, once per round, on every round.**

Prior thread bodies on a PR with a few rounds behind it outweigh the diff under
review, and none of them are worth keeping — what you need back is a verdict per
thread, not the threads. So do the whole of this file in one `Task` subagent,
launched after you have your findings and before you post any of them. Give it:

- the repo and PR number, and your login — `claude` in CI
- each finding you have, as its reviewer, criterion and severity, `path:line`
  and a sentence of the concern (the root cause, enough that a duplicate is
  recognisable) — including findings you have decided not to post inline, so
  that a thread still carrying one is not resolved as stale. For a `[docs]`
  finding add the text it objects to and the rewrite it suggests: the revisit
  rule below tests both
- this file's rules, and a request for exactly three things back: how many of
  your own threads the listing returned (0 when it came back empty), the thread
  ids it resolved, and per finding POST, SKIP or REVISIT. Behind a SKIP, the
  thread id. Behind a REVISIT, and behind a POST that corrects an earlier
  suggestion, the thread id and one line on what that thread asked for

A round that posts nothing inline still launches it — whether you found nothing
or judged none of it worth an inline comment. Stale-thread resolution is about
what a *previous* round left behind, and the round that fixes everything is
exactly the one that posts nothing inline; skip the subagent there and those
threads stay open forever. With genuinely no findings, pass an empty list and
ask for the thread count and the resolved ids.

The tracking comment is a top-level comment, not a thread: it never appears in
the list below, and reading it tells you nothing about whether a thread is still
live. The code at the site and the thread's own replies do.

Five aliases are available; raw `gh api graphql` is not permitted:

  gh list-review-threads <owner> <repo> <pr> [thread-cursor]
  gh list-resolved-review-threads <owner> <repo> <pr> [thread-cursor]
  gh show-review-thread <thread-id> [comment-cursor]
  gh reply-to-thread <thread-id> <body>
  gh resolve-thread <thread-id>

`reply-to-thread` is the only way to write into an existing thread — the
inline-comment tool opens a new one every time, i.e. a second unresolved entry
rather than a reply.

**Paging the threads:**

  gh list-review-threads cube-js cube <pr-number> [endCursor]

Returns the **unresolved** threads out of each page of 100 — `id`, `isOutdated`,
`path`, `line`, `originalLine`, and up to 25 comments (author + body) with
`comments.totalCount` and `comments.pageInfo`. Resolved threads are filtered
out, so nothing in this list is settled business.

Page to the end before deciding anything: the filter is applied after the page
is cut, so a page can come back with two nodes or none and still have a next
one. Follow the top-level `pageInfo.hasNextPage` — the one beside `nodes`, not a
thread's own `comments.pageInfo` — by passing its `endCursor` as the fourth
argument.

Judge a thread from the whole conversation, not its opening line — a reply is
often where the concern was answered or pushed back on. Where a thread's own
`comments.pageInfo.hasNextPage` is true, fetch the rest with

  gh show-review-thread <thread-id> <endCursor>

and repeat until `hasNextPage` is false. Without a cursor it re-reads from the
first comment, which you already have.

GitHub nulls `line` once a thread goes outdated; `originalLine` is the position
before the edits that outdated it — a tiebreaker between threads on one path,
never a current-diff line.

**Resolving your own stale review threads:**

Resolve a thread with `gh resolve-thread <thread-id>` when BOTH hold:
  - the first comment's `author.login` is yours
  - the concern is no longer live — the current diff addressed it (file/line
    gone, code rewritten, issue fixed), or it was never real and you are
    withdrawing the finding

`isOutdated` true means only that the surrounding code moved; on a file this
round touches it is not evidence the concern was addressed. Read the code at the
site before resolving.

Where a human replied, what they dispute decides. Pushing back on your verdict —
the fix is not in, the concern stands — keeps the thread open. Refuting the
finding itself, with you agreeing, closes it: a withdrawn finding is not live,
and leaving it open feeds it back to you every round. Resolve it and say so on
the thread with `gh reply-to-thread` — resolution alone does not distinguish
withdrawn from fixed, and the next round reads the thread, not this file.

Never resolve a thread a human opened, even if the concern looks addressed —
that is the reviewer's call. This includes the human whose login you run under:
resolve only threads you recognise as output of an earlier review round.

**Avoiding duplicate inline comments:**

Skip a finding when ALL hold for some thread in the list:
  - the first comment's `author.login` is yours
  - same `path`, and same `line` when `line` is non-null — an outdated thread
    has no line to test and is judged on its body alone
  - the body raises substantively the same concern (same root cause, same fix
    direction — wording need not match)

A different line or a shifted fix direction (different root cause) is not a
duplicate.

Report the skip so the review can note it in its top-level summary (e.g.
"Re-affirmed N prior threads still apply"). Do not post a "still applies" reply
on the thread — the unresolved state already says that, and a reply per round
buries the concern under its own echoes.

**Findings that revisit an earlier round:**

The reviewers don't read earlier rounds, so one can object to wording an
earlier round suggested, or ask for the reverse of what it asked for. The author
applies it, the next round objects again, and the PR never converges. Those
threads are resolved by now, so the listing above doesn't show them. Page

  gh list-resolved-review-threads cube-js cube <pr-number> [endCursor]

to the end the same way. It returns each resolved thread's `id`, `path`,
`originalLine`, the `author` and `body` of its opening comment, the number of
`replies` and the `lastReply`. Use only the threads whose `author` is you and
that you recognise as output of an earlier review round — you may be running
under a human's login — together with your open threads from the first listing.

A thread counts only when its request was applied. Leave out one whose
`lastReply` withdraws the finding or declines it, and for the rest check the
page: the wording the thread suggested is there, or what it asked to remove is
gone. A request nobody applied can't be revisited.

Test for a duplicate first. Only a finding that would otherwise be POST can
become a REVISIT, so each finding gets one verdict and the same one every
round.

Mark such a finding REVISIT when it is a `[docs]` finding under `clarity`,
`prose`, `consistency` or `conventions`, below **high**, and for some earlier
thread of yours either holds:
  - the text the finding mainly objects to is wording that thread suggested:
    the sentence it wants changed appears in the thread's rewrite. A thread
    often carries rewrites for a second page, so match on the page the wording
    landed on, not on the thread's `path`
  - the finding asks for the reverse of what the thread asked for: to restore
    what it had removed, move back what it had moved, shorten what it had
    expanded, or spell out what it had turned into a link

A finding that asks to add something new next to suggested wording — a sample,
a missing step — objects to nothing the thread wrote and is not a REVISIT. When
several threads match, report the latest.

The criterion label does not decide alone. A finding that says the text
disagrees with the code, and cites the code that shows it, is an `accuracy`
finding whatever its label, and is judged as one below.

A REVISIT finding is not posted inline. It goes in the tracking comment, where
a human decides whether another change is worth a round.

Every other finding is judged as before. An `accuracy`, `missing-docs`,
`wiring` or `surfaces` finding, a **high** one, and any `[general]` or
`[security]` finding stay POST even when they correct wording an earlier round
suggested: wrong is wrong whoever wrote it. Report the thread with such a POST,
so the comment can say it corrects an earlier suggestion.

Resolving a thread and skipping a finding as its duplicate say opposite things
about whether the concern is live, so no thread may end up in both lists. When
one does, the code at the site decides: either the fix is in — drop the finding
and resolve the thread — or it is not, and the thread stays open with the
finding folded into it.
