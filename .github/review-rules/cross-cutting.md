# Review rules: every PR

Read on every PR, whatever it touches. The format and how to add a rule are in
[`README.md`](README.md).

## correctness

### A released surface changes in a way an existing client can't survive

Flag removing or renaming an endpoint, response field, enum member, env var, config option, data model property or exported API; changing its type or default; or making an optional input required. Ask for the new surface beside the old one, still working.

### A released surface is removed without a deprecation that has shipped

Per `DEPRECATION.md`, a feature is marked deprecated for at least one stable release before removal. Flag a diff that deprecates and removes at once, or a removal that names no release carrying the deprecation. "Nobody uses it" is not evidence.

### Accepted input starts failing

Flag tighter validation or auth that rejects models, queries or tokens accepted before, or a changed status or error code clients branch on, when the PR doesn't say so. Not this: rejecting input that always produced a wrong result, if the PR states it.

### A persisted or cross-version format loses its old reader

Flag a renamed or reshaped stored value (cache and queue entries, Cube Store metadata, a token claim) whose reader accepts only the new form. Old records and nodes mid-upgrade still carry the old one: read both.

### A string another component matches on is reworded

Flag a changed error message or marker, such as `Continue wait`, that a client, driver, CubeSQL or test matches, with a matcher left on the old wording. Other versions still send it, so match both.

### A catch block swallows an error it didn't expect

Flag an empty `catch`, or one that logs or returns a default for any error. Narrow it to the expected case (type, code) and rethrow the rest. Not this: a side effect that must not fail the main work, such as telemetry, logged and with a reason.

### A read inside a `catch` throws past the error it handles

Flag a lookup, query or parse evaluated in a `catch` before the original error is handled or rethrown. If it throws, it replaces the error that mattered. Catch it separately.

### A thrown or rejected value is not an Error

Flag `throw x` or `reject(x)` where `x` is a string or was parsed from a remote reply or driver callback and isn't wrapped in an `Error`. It loses its stack and `instanceof` matching, and logs as `[object Object]`.

### A pure method is called for its side effect

Flag a call whose returned value is the whole point but is discarded: a bare `arr.filter(...)`, `str.replace(...)`, a builder that returns a copy. Nothing fails, the result just never arrives. Check the signature, not the name.

### A query result is spread into a call

Flag `push(...rows)`, `Math.max(...xs)` or `fn(...arr)` where the array is a query result or has no small fixed bound. Past roughly 120k elements V8 throws `RangeError: Maximum call stack size exceeded`. Use a loop or `concat`.

### A truthiness guard drops a `0`, `false` or `''` that differs from unset

Flag `...(x && { x })` or `x || default` where `0`, `false` or `''` means something other than unset (a limit, a flag that defaults to true). It is silently dropped. Ask for `x != null` or `??`. Not this: a boolean whose `false` equals its default.

### A comparator that subtracts `indexOf` puts missing items first

Flag `order.indexOf(a) - order.indexOf(b)` where an item can be absent from `order`: `-1` sorts it before every listed one. Rank a missing item as `order.length`.

### Month arithmetic with `Date.setMonth` overflows

Flag shifting a date by months with `setMonth(getMonth() ± n)` or `new Date(y, m ± n, day)`: May 31 minus three months gives March 3. Clamp the day to the target month's length or use the date library's `subtract`.

### A date-only comparison depends on the host's time zone

Flag a day-granular comparison built with local getters or that keeps the time of day, and a date-only string differenced against a timestamp. The boundary moves with the server's zone. Normalize both sides to the same zone first.

### A zone-less timestamp is parsed in the host's time zone

Flag `new Date(text)` or `Date.parse` on a timestamp without a zone, as Cube's results carry. JavaScript reads it as local time, but a date-only string as UTC. Parse it in the query's zone or append `Z`, and test under a non-UTC `TZ`.

### A keyword check on SQL text reads string literals and comments

Flag `includes('over')`, an aggregate regex or a keyword match run on SQL that still holds literals, quoted identifiers or comments: `'Twenty and over'` matches. Check the parsed SQL or text with the literals removed.

### OR terms join an AND-ed condition without parentheses

Flag generated SQL that appends `OR` terms to an `AND`-joined condition unparenthesized. They match rows the other terms, security filters included, exclude.

### A cache or coalescing key omits an argument that changes the result

Flag a memoize, cache or in-flight dedupe key that leaves out an input its value depends on: a flag, a time zone, a planner, a data source. A concurrent or later caller gets another request's answer.

### A release handler deletes a registry entry it may not own

Flag `map.delete(key)` in a timeout, release or abort handler that doesn't check `map.get(key)` is still the value it registered. It drops a later caller's entry. Ask for the check and a test with three participants.

### A timer outlives the phase it bounds

Flag a timer that bounds one phase, such as an acquisition timeout, but is cleared only when a later one ends. It stays armed and fires against whoever holds the resource by then. Clear it where its phase resolves.

### A sweep drops an in-flight entry whose promise is unsettled

Flag a periodic cleanup, TTL or LRU eviction of a pending-reply map that removes an entry not yet settled. Its reply finds nothing to resolve, so the caller hangs. Reject it on eviction.

### A deadline between requests doesn't bound a request that hangs

Flag a poll or retry loop whose deadline is read only between attempts while the request inside has no timeout of its own. One hung request waits forever.

### State that blocks a retry is written before the step it guards

Flag a flow that records "done" or "in progress" before awaiting a remote call that can fail, with no path that clears it. The failure leaves the work half-done and every retry refused.

### `killed` is read as "the process is gone"

Flag code that restarts a child process or reuses its files on `child.killed`. Node sets it when the signal is sent, not when the process exits. Await `exit` first.

### A streamed response is cut short as if it had finished

Flag `status()` or `writeHead` after a chunk may have gone out with no `res.headersSent` guard, and a clean `end()` of a stream that failed midway. The client reads a complete body. Destroy it, or send an in-band error.

### A process-level error handler competes with another

Flag a new `process.on('uncaughtException' or 'unhandledRejection')` that returns without exiting while a library or the server's own handler can still exit, or the reverse. One handler decides.

### A list env var replaces a library's defaults

Flag newly setting a list variable a library also defaults, such as `NODE_OPTIONS`, `NO_PROXY` or `*_DISABLED_*`, without the values it applies when unset. The old defaults vanish silently. Restate them and test the whole list.

## performance

### A shared process buffers an unbounded payload

Flag reading a whole result set, file or body into memory (`.text()`, `readFile`, `read_to_end`, collecting a stream) on a server path with no cap. One large query then takes the instance down for everyone. Stream it or bound it.

### A reconnect or retry loop doesn't back off

Flag a reconnect or retry on a fixed or zero delay after a failure, or an error logged on every attempt. An outage becomes a request and log storm. Ask for capped exponential backoff with jitter, and one report per outage.

### A change made for a metric worsens it

Flag a refactor or migration made for latency, memory, bundle size or allocations whose diff makes that metric worse, or that shows no measurement. Not this: a trade-off the PR states and justifies.

## quality

### Duplicated code past the extraction threshold

Flag three or more consecutive statements with the same structure in two places, and name where the shared function should live. Below that threshold, leave it: two similar blocks aren't worth an abstraction.

### A hand-rolled retry, timeout or memoization

Flag a loop with `try/catch`, a recursive re-call or a `Promise.race` timeout written inline where `@cubejs-backend/shared` has a helper (`asyncRetry`, `retryWithTimeout`, `withTimeout`, `asyncMemoize`) or the package has its own.

### A workspace doesn't reference a workspace it imports

Flag a package compiled by the root `tsc --build` that imports another TypeScript workspace missing from its `tsconfig.json` `references`. A clean or parallel build can then fail with TS2307 while an incremental one passes.

### An internal ticket ID or link reaches users

Flag an internal tracker ID (`CUB-123`, `CORE-123`) or link in an error message, log line, docs page or generated file. Users can't open it. Link the GitHub issue instead.

### A logging guard goes quiet for the life of the process

Flag a module-level `Set` or `Map` that de-dupes warnings, stops at a cap and has no window that re-arms it. It then hides every new problem. Ask for a TTL or rolling window, and one line saying the cap was hit.

## testing

### A bug fix doesn't pin the case that broke

Flag a fix for shipped behavior with no test that fails on the old code. If the diff doesn't make that obvious, ask the author to confirm they saw it fail. "In a follow-up" doesn't count. Not this: docs-only changes, or a fix for unreleased code.

### A fix is tested below the level where it broke

Flag a fix for wrong query results, a driver or an API covered only by a mock or a SQL string match when an integration suite (`cubejs-testing`, `cubejs-testing-drivers`, a package's `test/integration`) can run the case. Extend the suite that exists.

### A bug no test can express leaves nothing behind

When no test can reach the failure (a race, a provider outage, scale), flag a fix that adds no guard at all. Ask for a rule in `.github/review-rules/` that names the shape of the mistake, so the next one is caught.

### A test only asserts that deleted code is gone

Flag a new test whose sole assertion is that a removed behavior no longer happens. It pins a mechanism that doesn't exist. Not this: a regression test of the corrected behavior, which fails on the old code.

### A test is deleted, skipped or loosened to pass

Flag a removed or skipped test, a widened tolerance or a rewritten snapshot when the PR doesn't say why the old expectation was wrong or where its coverage went.

### An expected rejection passes when nothing throws

Flag a test that asserts inside `catch` with no `expect.assertions` or failure after the call: it passes when the call resolves. Use `await expect(...).rejects`.

### A mock or env var is restored in the test body

Flag a spy, stub, fake timer or `process.env` change on a shared target that the test body restores: a failed assertion skips it and breaks the next test. Restore it in `afterEach`.

### A time zone test passes only because CI runs in UTC

Flag a test of time zone or date boundary behavior that relies on the ambient zone. Local and UTC agree on CI, so the bug can't show. Pin a non-UTC `TZ` or pass the zone explicitly.

### An assertion breaks on insignificant whitespace

Flag an exact comparison of multi-line SQL, CLI output or templates that fails when only indentation or surrounding whitespace moves. Normalize or trim both sides, except where the whitespace is what the test checks, as in YAML.

## injection

### A value is escaped by hand

Flag a request value put into SQL as `'${value}'` or with an ad hoc `.replace()`. Use a bound parameter, or the dialect rules in `packages/cubejs-backend-shared/src/sql-escape.ts`: quote doubling alone is wrong where the backslash escapes.

### A value reaches the text of a shell command or script

Flag a user, model or config value interpolated into a shell string. Double quotes still evaluate `$(…)` and backticks. Pass an argv array without a shell, with `--` before a value that could start with a dash.

### An untrusted link is rendered without a scheme check

Flag a URL from query results or the data model used in an `href` or navigation without an allowlist of schemes. A row value can carry `javascript:`.

## auth

### An auth exemption is decided by matching the request URL

Flag middleware that skips or relaxes auth by testing `req.url` or an unanchored path regex. `req.url` includes the query string, so any route opts itself in with `?x=<pattern>`. Let the route declare it.

### A secret is compared with `===`

Flag a token, signature or password compared with ordinary string equality where a remote caller supplies one side. Check the type and byte lengths, then use `crypto.timingSafeEqual`. An unset secret must refuse, not match an empty string.

### A credential is accepted at its expiry instant

Flag an expiry check written `now > expiresAt`: the credential still passes at its exact expiry. Refuse at `>=`, so the boundary fails closed.

### A missing policy entry is treated as unrestricted

Flag access code that reads an absent role, policy or member entry as "allow all". Only an explicitly absent policy set means unrestricted; a missing entry in one that exists grants nothing.

### A caller-supplied security context is filtered by a key denylist

Flag code that merges a caller's security context into a signed or trusted one after deleting a few keys. Access rules read the sibling keys too. Allowlist what a caller may set.

### A host is checked with string operations

Flag a host, origin or redirect check made with `split`, `startsWith`, `endsWith` or a raw glob on a URL. `#`, `?` and `@` end the authority for the client but not for the string check. Parse the URL, then compare hosts.

## code-execution

### A path containment check only looks at the string

Flag `includes('..')`, `startsWith` or a `path.relative` regex as the only gate before a file access whose path a caller controls. A symlink has no `..`. Resolve real paths, then compare on a separator boundary.

## tenant-isolation

### A background task trusts the request context for its tenant

Flag an interval, socket handler or scheduled refresh that reads the tenant or security context from ambient or module-level state instead of its own arguments. Outside the request it is empty or another tenant's.

## exposure

### A log line carries request data or credentials

Flag a logger call that passes a request, headers, a token, connection options or query values. Pass identifiers such as `requestId`. Query values go through `redactLogParams` in `cubejs-backend-shared`; don't add a second redactor.

### A token-masking regex misses part of the alphabet

Flag a regex that masks a JWT or base64url token with a class that lacks `_` or `-`. The match stops at the first one and leaves the tail readable.

### A redaction regex over untrusted text is quadratic

Flag a masking regex that can start anywhere in a long run and scan to its end, such as `[a-z0-9+.-]*://`. A large input blocks the event loop. Bound the run or anchor its start.

### A path redaction misses the URI form

Flag a path or credential redaction tested only on the bare form. A `file:` or `jdbc:` URI carries the same value after a `:` or `/`, which a lookbehind for bare paths misses. Test both.
