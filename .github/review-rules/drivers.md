# Review rules: data source drivers

Read when the diff touches a `packages/*-driver` package or the driver tests.

## correctness

### A driver error is thrown as the client library's plain object

Flag a query error from a client library or REST API thrown or emitted as is when it isn't an `Error`. The API then reports `[object Object]`. Wrap it, and keep the engine's message and code.

### A failure is classified from its message text alone

Flag retry or error handling that matches a driver's message when the client exposes a code, class or status. Wording changes between versions and locales. If text is all there is, test it with the engine's real output.

### An env var is decoded more strictly than the core does

Flag a driver that reads a boolean or number from `process.env` with its own check, such as `=== 'true'`. Use `getEnv` with the `dataSource`, so accepted spellings and per-data-source variables work the same everywhere.

### A connection test proves less than a query needs

Flag a `testConnection` that succeeds without authenticating or reaching the warehouse, or that swallows the engine's error. The first real query then fails with the cause hidden.

### A top-row query leaves NULL order to the engine

Flag generated or test SQL that takes the first row of an `ORDER BY` on a nullable column without `NULLS LAST` or a not-null filter. Postgres puts NULL first on `DESC`, BigQuery on `ASC`.

### An `async` method drops the `cancel()` of the promise it returns

Flag an `async` driver `query()` or `downloadQueryResults()` that returns a promise carrying `cancel()`. `async` wraps it in a new promise without `cancel()`, so a timed-out query keeps running in the data source. Drop the `async`.

## performance

### A vendor client keeps defaults that don't fit a server

Flag a new cloud or database client built without a deliberate timeout and retry setting. Some hold a call for a minute and don't retry a failed credential fetch. Check that the settings reach every method called.

## quality

### A vendor API is called by hand

Flag new code that calls a vendor's API by URL, or hand-builds its auth, retries or job polling, when the vendor ships an official client. Use the client, even as a new dependency.

## exposure

### A driver error quotes credentials or local paths

Flag a driver error returned to an API caller that can include a connection string, password, key or key file path. Client libraries quote them. Strip them from the response and keep the engine's own message.

### A driver dependency contacts hosts the user did not configure

Flag a new or upgraded client library that probes a cloud metadata address on load, outside its credential chain, with no way to turn that off. It adds latency and trips security monitoring in locked-down networks.
