# Review rules: CI and images

Read when the diff touches `.github/` or a Dockerfile.

## correctness

### A "nothing changed" guard misses untracked files

Flag a step that checks a generator's output with `git diff --exit-code` alone. It never lists untracked files, so a file generated for the first time passes. Add a `git status --porcelain` check, and don't `git add` first.

### A committed generated file has no job that regenerates it

Flag a new or moved committed codegen output (FlatBuffers bindings, OpenAPI clients) that no CI job regenerates and compares. It drifts from its source with nothing failing.

### A step leaves an untracked file in the checkout

Flag a workflow step that writes a scratch file into the workspace: it breaks any later clean-tree check and can end up in a published package. Use `RUNNER_TEMP`, or add it to `.gitignore` when `hashFiles()` needs it.

### A `run:` block that checks exit codes itself leaves errexit on

Flag an `RC=$?` or a retry loop around a bare command in a bash step without `set +e`. GitHub runs bash with `-e`, and `set -uo pipefail` doesn't clear it, so the handler is dead code.

### An early-exiting reader sits behind a long producer under `pipefail`

Flag `git log`, `find` or `gh api` piped into `head -n 1` or `grep -q` under `pipefail`. SIGPIPE makes the pipeline exit 141 at random. Use a reader that drains, or a process substitution.

### `git rev-list --reverse --max-count=1` is read as the oldest commit

Flag `--max-count` or `-n` next to `--reverse` to find a range's first commit. Git limits before it reverses, so this yields the newest. Take `tail -n 1` of the unreversed list.

### An API failure is read as an empty answer

Flag a step that branches on the empty output of `gh … 2>/dev/null || true` as a fact, such as "no PR" or "no changes". The same string means the call failed. Tell the two apart, or fall back to the safe side.

### A single-quoted script contains an apostrophe

Flag an apostrophe inside a script passed as `bash -c '…'`, comments included. It closes the quote and the outer shell parses the rest. Reword it.

### A Dockerfile retry loop uses a brace range

Flag `for i in {1..3}` in a Dockerfile `RUN`. `RUN` uses `sh`, which is dash on Debian images: the loop runs once and never retries. Write `for i in 1 2 3`.

### A job output contains a secret

Flag a job `outputs:` value built from a secret. GitHub drops it with only a warning and the consumer reads an empty string. Pass the non-secret part and rebuild the rest where it is used.

### A path filter is narrower than what the job builds

Flag a `paths:` filter or change check that omits something the job compiles: a Dockerfile's `COPY` sources, a Cargo `path =` or workspace dependency, the Dockerfile or the workflow itself. The break then shows only on master.

### A skip guard checks fewer artifacts than the step it skips builds

Flag an "already built" check or cache key that tests one artifact, or one package's inputs, while the skipped step produces several. It ships stale output or skips a needed build with nothing failing.

### A gate trusts the newest run in the history

Flag a gate that takes its base from the newest matching run or tag without checking that the commit is an ancestor of `HEAD` in this checkout. A later push can finish first. Keep walking to the newest usable one.

### A shallow clone is asked an ancestry question

Flag `merge-base` or `--is-ancestor` in a job whose checkout is shallow and doesn't deepen first. The history stops at the graft and the answer is wrong, not an error.

### A diagnostics upload decides whether the job passed

Flag an `upload-artifact` step that carries only logs, reports or traces without `continue-on-error: true`. An artifact service error turns a passing suite red. Not this: an artifact a later job needs.

### A headless Claude step can defer its work

Flag a `claude-code-action` step without `CLAUDE_CODE_DISABLE_BACKGROUND_TASKS`. The run ends with its first result, so a review that waits on a background subagent posts nothing while the job stays green.

### A script buffers a git listing with Node's default limit

Flag `execFileSync` or `spawnSync` of `git ls-files`, `git diff --name-only` or similar without `maxBuffer`. Past 1 MiB it throws `ENOBUFS` in a repository this size.

## supply-chain

### An image is based on an unsupported release

Flag a `FROM`, base `ARG` or apt source that names a distribution past its security support. For a third-party base that doesn't name its suite, read `/etc/os-release` in the image. A retry or snapshot pin isn't a fix.

### A download is neither verified nor retried

Flag a new key, archive or binary fetch in a workflow or Dockerfile with no checksum or signature check, or with no retry. A single flaky host fails a release, and an unverified one can replace what ships.

### PR-controlled files run in a job that holds secrets

Flag a step in a comment-triggered or `workflow_run` job that runs a script, action or config from the PR's checkout. Take it from the base commit, as `claude-code-review.yml` does with its review config.
