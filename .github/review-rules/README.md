# Review rules

Concrete, diff-visible failure modes the Claude review checks, one per rule. The
reviewers in `.claude/agents/` hold what each of them looks for in general;
these files hold the specific mistakes worth naming.

| Where | What | Read when |
| --- | --- | --- |
| `cross-cutting.md` | rules for the whole repository | every PR |
| `<scope>.md` | rules for one package or area | the diff matches a path in that scope |
| `../architecture-rules/` | decisions about how the system is put together, each with an owner | see its [README](../architecture-rules/README.md) |

`manifest.txt` maps path globs to the scoped files. Several globs may select one
file, and one path may select several files. `../actions/resolve-review-rules.sh <pr>`
prints what a PR selects; the review workflow puts that in the prompt.

The review reads these files from the PR's base commit, so an edited rule takes
effect after its PR merges.

## Format

    ## <criterion>

    ### <the rule>

    <what to flag, why it breaks, what to ask for>

- `<criterion>` is a slug from `cube-review-general` or `cube-review-security`,
  such as `correctness` or `injection`. It decides which reviewer applies the
  rule and how its findings are labelled.
- **One failure mode per rule, and at most 280 characters under a heading.** A
  longer one is usually several rules, so split it. Editing a rule brings it
  under the cap too.
- Name something findable in a diff: a path, a symbol, a shape of change. State
  the invariant and stop; the incident behind it belongs in the PR.
- This repository is public. No customer names, internal ticket IDs or internal
  hosts.

Documentation rules live in `docs-mintlify/CLAUDE.md`, not here.

`../actions/check-review-rules.py` checks the format and the manifest in CI.

## Adding a rule

Put a rule for one package or area in its scoped file, and a general one in
`cross-cutting.md`. For a new scope, create the file and map its paths in
`manifest.txt`. A decision about where state lives, who owns a responsibility
or which path a call takes is an architecture decision, not a review rule.
