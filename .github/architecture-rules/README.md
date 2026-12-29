# Architecture rules

An architecture rule records a decision about how the system is put together:
where state lives, which component owns a responsibility, which path a call
takes. A diff can be correct, tested and readable and still move against one.

| | `../review-rules/` | here |
| --- | --- | --- |
| Says | "this code is wrong" | "this is not how we build this" |
| Resolved by | the author fixing the code | the author changing the design, **or** the owner accepting an exception |
| Owner | none, anyone can apply it | exactly one, named in the decision |

## Where the decisions live

- `cross-cutting.md`: decisions that span packages, read on every PR.
- `<package>.md`: decisions of one package, read when the diff touches it.
  `manifest.txt` maps path globs to these files, in the format of
  `../review-rules/manifest.txt`.

A decision that constrains more than one package goes in `cross-cutting.md`,
even if the code it fires on today lives in one place.

## Every decision has exactly one owner

The `**Owner:** @handle` line is mandatory: a decision nobody owns can't be
excepted, so it turns into dogma or noise. Name one person, not a team. A
decision is added with its owner's agreement, in a PR they review.

## The exception protocol

An architecture rule firing is not a request for changes. It is a fork:

1. **Change the design** so the rule no longer fires. This is the default.
2. **Get an exception from the owner**, as a comment on the PR:
   `Architecture exception accepted: <decision> — <one line why>`.
   - It has to come from the owner's own account. The author relaying it, a
     reviewer's approval, an issue or a `TODO` in the diff doesn't count.
   - An owner who is the PR author still says it, in a comment or in the PR
     description.
   - It covers that deviation only. If a later push deviates further, the rule
     fires again on the new part.
3. **Change the decision** when it is wrong now: edit it in its own PR, with the
   owner as reviewer.

## What the review does

`cube-review-architecture` applies the decisions, and
`.claude/commands/cube-review.md` posts what it returns. The pass is skipped
when no file the PR selects holds a decision. Like the review rules, decisions
are read from the PR's base commit.

## Adding a decision

One decision per heading. Write "Fires when" as signals someone can find in a
diff, not as principles. The review rules' length cap doesn't apply here, but
keep it short: state the decision and its signals, then stop.

```md
### <the decision, stated as the outcome it wants>

**Owner:** @handle

**Decision.** What the architecture is, and what follows from it.

**Fires when**

- <a path, a symbol, a shape of change>

**Not this.** The carve-outs, so the rule stays quiet on ordinary work.

**Current state.** Where the tree doesn't match yet, and what that means for the
review. Usually: fires on new deviation, not on maintaining what exists.
```
