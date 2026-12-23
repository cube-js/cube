# Review rules: client libraries and playground

Read when the diff touches `packages/cubejs-client-*` or
`packages/cubejs-playground`.

## correctness

### A stale async result replaces newer state

Flag an async callback that sets state after a query changed or the component unmounted, with no cancellation, request identity or ordering guard. A slow response then overwrites a newer one.

### A value a state updater assigned is read after the setter

Flag a `setState` updater that writes to an outer variable or ref the caller reads next. React may run it later, at render, so the read sees the old value. Compute the value first and pass the setter a pure updater.

### An array from props, a hook or a result set is mutated

Flag `.sort()`, `.splice()`, `.reverse()` or a write to an element of an array that came from props, a hook or `ResultSet`. It is shared, so every consumer changes. Copy it first.

### A memoized context tracks only some of what it holds

Flag a `useMemo` for a context value or hook result that uses fields its dependency list omits. Consumers keep stale callbacks. Depend on every used value.

### An effect's timer or subscription re-arms on every render

Flag an effect that starts a timer, poll or subscription with an object built during render in its dependencies, or with no cleanup. Each render starts another one.

### A promise is left without a rejection handler

Flag `void refetch()`, a bare `load()` or an async event handler awaiting outside a `try`. A failed request becomes an unhandled rejection in the host application. Catch it and expose the error.

### A built-in newer than the supported runtimes

Flag a call in a published client to a browser or Node built-in newer than the build target with no fallback, or one that exists only in secure contexts. Babel compiles syntax, not missing APIs.

### An HTTP method set for one endpoint applies to all

Flag a transport constructed with a fixed `method` and reused for an endpoint that needs another. The option overrides every request, so `meta`, which is GET-only, fails when the transport is pinned to POST.

### An error is shown with `JSON.stringify`

Flag `JSON.stringify(error)` in user-facing text where `error` can be an `Error`: `message` isn't enumerable, so it prints `{}`. Use its message.

## quality

### Memoization with nothing to gain

Flag `useMemo` or `useCallback` that saves no real work and whose identity no consumer depends on. Not this: a reference a dependency list or memoized child needs, or a hook's return value, which users may depend on.

### Debug code is left in

Flag added `console.log` calls, commented-out code or debug branches in a client library or the playground. A deliberate `console.warn` or `console.error` in an error path is fine.
