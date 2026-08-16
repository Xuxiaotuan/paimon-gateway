# Task 5 Report: asynchronous query submission and idempotent callbacks

## Implementation

- Added `QuerySubmissionService` to create an `ANALYZING` job, persist the submitted policy snapshot and idempotency key, transition it to `SUBMITTED`, and only then invoke the `FlinkJobGateway` interface.
- Added tenant-scoped idempotency lookup to the existing in-memory job store. It stores the job identity rather than a stale snapshot, so retries return the current job status.
- Added `ResultPathFactory`, which emits only `queries/{tenantId}/{queryId}/{attempt}/` and rejects unsafe tenant path characters.
- Added HMAC-SHA-256 Job Tokens bound to the query ID and attempt. Callbacks require `queryId`, `attempt`, `eventId`, `status`, and `jobToken`; the existing atomic event-identity store applies a callback once.
- Added `POST /api/queries`, which requires `Idempotency-Key` and returns `202 Accepted` with `queryId`, and `POST /internal/query-events`, which returns whether the event was newly applied.
- Added the `FlinkJobGateway` boundary only. No Flink implementation, metadata feature, or `pom.xml` change was introduced.

## TDD RED/GREEN evidence

All Maven commands used JDK 17:

```sh
JAVA_HOME=$(/usr/libexec/java_home -v 17) mvn -f gateway-api/pom.xml test ...
```

1. RED: added `QuerySubmissionServiceTest` before Task 5 production code, then ran:

   ```sh
   mvn -f gateway-api/pom.xml test -Dtest=QuerySubmissionServiceTest
   ```

   It failed at test compilation because `QuerySubmissionService`, `FlinkJobGateway`, `ResultPathFactory`, Job Token support, and callback/submission contracts did not exist.

2. GREEN correction: the initial implementation returned an `ANALYZING` snapshot for an idempotent retry. The focused test failed as expected; storing the job identity and resolving the latest job fixed it.

3. GREEN: the focused command passed: 3 tests run, 0 failures, 0 errors. Coverage includes the server-owned result path and policy snapshot, idempotent submission, and an idempotent duplicate `FINISHED` event.

4. Final JDK 17 verification:

   ```sh
   mvn -f gateway-api/pom.xml test
   git diff --check
   ```

   The module suite passed 33 tests with 0 failures and 0 errors. `git diff --check` exited 0.

## Scope and remaining limits

- The project currently has only an in-memory store. The gateway call is sequenced after in-memory save and transition, but a durable database transaction/after-commit hook is not available to exercise here. A production persistence adapter must preserve this ordering with an actual transaction boundary.
- The default Spring service uses a local-development signing secret and a no-op `FlinkJobGateway`; deployment must inject a protected signing secret and real gateway implementation.
- The pre-existing untracked `gateway-api/target/` directory was not staged or committed.
