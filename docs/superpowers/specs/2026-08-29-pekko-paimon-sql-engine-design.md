# Pekko Paimon SQL Engine Design

## Goal

Add a small Scala query service that can execute bounded, read-only SQL directly against Paimon without requiring Flink or Kubernetes for preview queries. The public Gateway API, authentication, authorization, SQL policy, audit, lifecycle state, and result download contract remain stable.

The first release proves one complete path:

`SQL -> Calcite logical plan -> Paimon scan/read -> Pekko Streams -> bounded JSON result`

This is deliberately a single-node execution engine. It borrows the useful execution model from Flink—planning, physical operators, bounded parallelism, cancellation, and observable state—without implementing a distributed scheduler or shuffle network in the first release.

The separate `pekko-reference` repository remains independent. This project does not import its unfinished modules, depend on its snapshots, or modify its working tree. A stable versioned execution contract defined here can later be implemented by that runtime.

## Scope

### Included in the first release

- One read-only SQL statement per query.
- One Paimon table per query.
- `SELECT` projection, `WHERE` predicates, and `LIMIT`.
- `SELECT *` and explicit column lists.
- Predicate, projection, partition, and limit pushdown where the Paimon API supports them.
- A fixed Paimon snapshot selected when execution starts.
- Bounded split parallelism through Pekko Streams.
- Query timeout, cancellation, row limit, SQL size limit, concurrency limit, and split limit.
- JSON preview results compatible with the existing Gateway result/download flow.
- Gateway backend routing so PREVIEW can use Pekko while EXPORT and runtime-metadata queries continue using the existing Flink path during migration.
- Local filesystem and object-store-backed Paimon warehouses supported by the selected Paimon catalog implementation and configuration.

### Explicitly excluded from the first release

- `JOIN`, `UNION`, subqueries, CTEs, window functions, and recursive queries.
- `GROUP BY`, aggregate functions, `DISTINCT`, and `HAVING`.
- `ORDER BY`, because globally ordered output requires a sort and potentially a shuffle.
- Inserts, updates, deletes, schema changes, and every other write operation.
- Streaming SQL and continuous queries.
- Multi-node scheduling, remote workers, network shuffle, checkpointing, and automatic task recovery.
- CSV/Parquet export through the Pekko backend. Existing Flink export remains available during migration.
- Direct source-code reuse from `pekko-reference` before its execution protocol is stable.

Unsupported SQL is rejected during planning, before a Paimon scan is created.

## Architecture

The initial deployment contains one new internal Scala service and keeps the Gateway as the control plane.

```mermaid
flowchart LR
    UI[Web / API Client] -->|submit SQL| GW[Spring Gateway]
    GW --> AUTH[Auth + Policy + Audit]
    AUTH --> DB[(PostgreSQL\nquery lifecycle)]
    AUTH --> ROUTER[Execution Backend Router]
    ROUTER -->|PREVIEW| HTTP
    ROUTER -->|EXPORT / metadata| FLINK[Existing Flink Backend]

    subgraph PQS[Pekko Query Server - Scala]
        HTTP[Internal HTTP API]
        SUP[Query Supervisor]
        CALCITE[Calcite Parser + Validator]
        PLAN[Logical to Physical Planner]
        EXEC[Pekko Streams Executor]
        HTTP --> SUP --> CALCITE --> PLAN --> EXEC
    end

    EXEC --> CAT[Paimon Catalog]
    CAT --> SCAN[Paimon TableScan / TableRead]
    SCAN --> WH[(Paimon Warehouse)]
    EXEC -->|stream bounded JSON| GW
    GW --> RESULT[(Existing Result Store)]
    GW -->|state + result metadata| DB
    UI -->|poll / download| GW
```

### Responsibility boundaries

| Layer | Responsibility | Must not own |
|---|---|---|
| Web | Submit, poll, cancel, and download UX | SQL policy or engine state |
| Gateway API | Authentication, authorization, tenant context, public contract | Paimon row decoding |
| Gateway control plane | Policy, lifecycle persistence, backend selection, audit, result publication | SQL physical execution |
| Pekko query service | SQL validation, physical planning, bounded execution, cancellation, result streaming | Public identity, tenant policy, durable lifecycle |
| Paimon access | Catalog lookup, snapshot selection, pushdown, split planning, row reading | HTTP or job state |
| Storage | Paimon files and published result bytes | Query planning |

## Component design

### Gateway backend abstraction

The Gateway gains one `QueryExecutionBackend` boundary. It accepts a server-issued execution request and returns a streamed preview response or a typed failure. Two implementations exist:

- `FlinkQueryExecutionBackend` adapts the current `FlinkJobGateway` behavior.
- `PekkoQueryExecutionBackend` calls the internal Scala service.

Routing is configuration-driven by query intent. The migration configuration initially routes only PREVIEW to Pekko. EXPORT and runtime metadata stay on Flink until equivalent operators and result writers exist.

The public submission, status, cancellation, and download endpoints do not expose which backend ran a query. Backend identity and engine version are recorded in internal job metadata and audit events.

### Internal execution contract

The Gateway sends a versioned request over internal HTTP:

```json
{
  "protocolVersion": "1",
  "queryId": "uuid",
  "attempt": 1,
  "tenantId": "tenant-a",
  "catalog": "catalog-name",
  "database": "database-name",
  "sql": "select id, name from users where id > 10 limit 100",
  "snapshot": null,
  "limits": {
    "maxRows": 1000,
    "timeoutMillis": 30000,
    "maxSplits": 256,
    "parallelism": 4
  }
}
```

The service selects a snapshot when `snapshot` is absent and records that choice internally for planning and audit. Protocol v1 returns one chunked JSON object with exactly the current result contract:

```json
{
  "columns": ["id", "name"],
  "types": ["INT NOT NULL", "STRING"],
  "rows": [[11, "Ada"]],
  "truncated": false
}
```

The Gateway consumes the body with backpressure, writes it through the existing result-store abstraction using a temporary object/file, and publishes it atomically only after a complete successful response. The request's `protocolVersion` negotiates this wire shape; it is not echoed in the v1 response.

The internal request carries tenant identity for observability and catalog selection, but the query service does not make public authorization decisions. Service-to-service authentication and catalog credentials come from deployment configuration, never from user SQL or response payloads.

### SQL frontend

Apache Calcite parses and validates SQL against a catalog-backed schema adapter. Validation performs these checks before execution:

1. Exactly one statement is present.
2. The statement is a query and contains no write operation.
3. The relational plan contains only the accepted node shapes: table scan, filter, project, and a sort node used solely to represent `LIMIT` without ordering.
4. Exactly one table is referenced.
5. All identifiers resolve in the selected catalog and database.
6. The effective row limit is at most the server-configured maximum. A missing limit is replaced by the maximum; a caller-supplied limit above the maximum is rejected rather than silently changed.

Calcite is used for syntax, name resolution, type checking, and expression normalization. It is not used as a second storage engine and does not enumerate table rows itself.

### Physical plan

The planner lowers the accepted Calcite tree into a small typed physical plan:

```text
Limit
  Project
    Filter
      PaimonScan
```

Nodes that are absent from the SQL are omitted. The first release has no generic graph scheduler; this fixed operator family is enough to establish correct boundaries without inventing unused abstractions.

`PaimonScan` contains the table identifier, selected snapshot, requested field indexes, translatable predicates, residual predicates, and planned splits. Every physical plan is immutable and can be serialized to a diagnostic representation without catalog secrets.

### Paimon access

The service uses Paimon's native Java table API rather than reading data files directly:

1. Resolve the table through the configured Paimon catalog.
2. Select and record one snapshot for the entire query.
3. Build a read with projected columns and translated predicates.
4. Plan splits and reject the query if the configured split cap is exceeded.
5. Read each split with `TableRead`.
6. Convert Paimon `InternalRow` values to JSON using the resolved Paimon `RowType`.

Using the native table API is required because Paimon files alone do not encode the complete query semantics. Snapshot manifests, delete/merge behavior, schema evolution, partition pruning, and primary-key table semantics must be interpreted consistently by the matching Paimon version.

Predicate translation starts with comparisons, null checks, boolean conjunction/disjunction, and `IN` over literals when supported by Paimon. Any valid expression that cannot be pushed down is evaluated as a residual filter in the Pekko stream. Unsupported data types or expressions fail explicitly; they never produce approximate results.

### Pekko Streams execution

One typed `QuerySupervisor` owns every active execution. For each accepted request it creates:

- a cancellation handle backed by a Pekko Streams `KillSwitch`;
- a deadline timer;
- a split source;
- a bounded asynchronous split reader stage;
- residual filter and projection stages;
- a global row-count limiter;
- a JSON framing stage connected to the HTTP response.

Split reading uses configurable bounded parallelism. Backpressure from the Gateway propagates to the split readers, so the engine does not collect all rows into memory. The global limit cancels remaining split work after enough rows have been emitted. With `ORDER BY` excluded, rows from parallel splits have no defined order.

The service enforces a global maximum number of active queries and rejects excess work with a retryable overloaded error. Per-query actors are ephemeral; durable state remains in the Gateway database.

### Result publication

Preview output is bounded and streamed to the Gateway. The Gateway writes to the existing result-storage abstraction, computes size and SHA-256 while streaming, and only creates durable result metadata after the write completes. A failed, timed-out, or cancelled stream deletes its temporary result and cannot publish a downloadable partial file.

The protocol-v1 JSON response and public download contain only `columns`, `types`, `rows`, and `truncated`. Protocol version, selected snapshot, derived row count, backend identity, and engine version remain internal planning/audit metadata. They are reserved for a future explicitly negotiated compatible extension and must not appear as an undocumented second v1 response shape. Public downloads continue to use the existing signed grant and revocation rules.

## Lifecycle and data flow

1. The caller submits SQL to the existing Gateway endpoint.
2. The Gateway authenticates the caller, resolves tenant/catalog context, applies SQL policy, persists the query, and records an audit event.
3. The backend router selects Pekko for a PREVIEW query when enabled.
4. The Gateway marks the attempt dispatched and calls the query service.
5. The query service validates SQL, selects one Paimon snapshot, creates the physical plan, and begins a backpressured response.
6. The Gateway transitions the query to RUNNING when the response headers and execution metadata are accepted.
7. Paimon splits are read concurrently within configured limits; rows flow through residual filter, projection, limit, JSON encoding, HTTP, and the Gateway result writer.
8. On successful end-of-stream, the Gateway atomically publishes the result, persists metadata, and transitions the query to FINISHED.
9. On planning failure, timeout, cancellation, transport failure, or read failure, the Gateway records the typed cause, removes temporary bytes, and transitions the attempt to FAILED or CANCELLED according to the existing state machine.
10. Poll and download behavior remains unchanged for clients.

Cancellation is idempotent. The Gateway revokes result access first, sends a cancel request containing `queryId` and `attempt`, and removes any temporary result. A query-service restart interrupts active requests; the Gateway treats the lost connection as a retryable backend failure according to the existing retry policy.

## Limits and defaults

Defaults are deployment configuration, not hard-coded API promises:

| Limit | Initial default | Purpose |
|---|---:|---|
| SQL text | 64 KiB | Bound parser input |
| Result rows | 1,000 | Keep preview bounded |
| Query timeout | 30 seconds | Bound resource occupancy |
| Planned splits | 256 | Prevent accidental wide scans |
| Split parallelism | 4 | Bound file readers and memory |
| Active queries per service | 4 | Apply admission control |
| Buffered result chunks | Small bounded buffer | Preserve end-to-end backpressure |

Deployment may lower these values. Raising them requires capacity testing because preview is not an export path.

## Error contract

The query service returns stable typed codes with a safe message and a correlation identifier:

- `INVALID_SQL`
- `UNSUPPORTED_SQL`
- `TABLE_NOT_FOUND`
- `SNAPSHOT_NOT_FOUND`
- `UNSUPPORTED_TYPE`
- `SCAN_LIMIT_EXCEEDED`
- `TIMEOUT`
- `CANCELLED`
- `OVERLOADED`
- `CATALOG_UNAVAILABLE`
- `INTERNAL_EXECUTION_ERROR`

Policy rejection remains a Gateway error because policy is a control-plane concern. Internal exceptions, file paths, credentials, and stack traces are logged with the correlation identifier but are not returned to callers.

## Configuration and compatibility

The Scala service targets Java 17, Scala 2.13, Apache Pekko 1.1.x, Calcite 1.39.x, and the same Paimon 1.2.x line already selected by the project. Exact patch versions are pinned in the implementation plan and verified together because Paimon and Calcite type APIs are version-sensitive.

The new service is a standalone SBT build inside this repository and produces one executable assembly JAR. Runtime configuration is externalized so a server can change catalog, warehouse, credentials, limits, ports, and logging without rebuilding the JAR. Production startup passes an external configuration file; secrets use environment or secret mounts rather than source-controlled configuration.

Gateway routing remains reversible:

```yaml
gateway:
  execution:
    preview-backend: pekko

pekko:
  enabled: true
```

The controls are intentionally independent. `preview-backend` selects the persisted backend for new
PREVIEW attempts; `pekko.enabled` keeps the Pekko backend, cancellation, owner renewal, and recovery
available for already-persisted PEKKO attempts. Rollback therefore has two phases:

1. set `preview-backend: flink` but keep `pekko.enabled: true` and retain the Query Server base URL,
   service token, backend, and recovery so existing PEKKO attempts can finish, fail, or be cancelled;
2. after the database reports zero active PEKKO attempts, set `pekko.enabled: false` and optionally
   remove the Query Server and token.

Gateway startup fails when Pekko is disabled while active PEKKO work still exists. V13 uses a
database-time `execution_owner + execution_lease_until` fencing token and recovery processes only
expired owned work. It does not automatically classify ownerless active PEKKO as orphaned. A normal
upgrade from the last released version has no such tasks. Upgrade preflight must inspect Flyway
history and column existence before choosing a query: on V12, where `execution_owner` does not exist,
all active PEKKO attempts are treated as ownerless and a V12-compatible control plane must drain or
cancel them to zero before V13 migration; only a V13 schema may be queried for
`execution_owner IS NULL`. If ownerless active work exists after migration, the final Gateway fails
fast. Recovery requires an approved rollback to a control plane verified against the current schema,
or backup restoration/a dedicated migration tool; manual status, owner, or lease updates are
prohibited. Removing Flink from the deployment remains a later decision because EXPORT still
requires it.

## Relationship to `pekko-reference`

This repository owns the Paimon SQL vertical slice and protocol version 1. The `pekko-reference` project may later provide a remote implementation of the physical execution contract, but the integration boundary is data, not source code:

- immutable query and physical-plan identifiers;
- typed operator descriptors;
- split descriptors;
- result batch schema;
- cancellation and terminal status;
- protocol-version negotiation.

The first release keeps physical plans local and streams JSON. A later distributed release can switch the internal row transport to Arrow batches and dispatch split tasks to `pekko-reference` workers while keeping the Gateway API and SQL frontend unchanged.

## Delivery sequence

1. Add the Gateway backend interface around the current Flink implementation with no behavior change.
2. Scaffold the Scala query service and versioned internal API.
3. Implement Calcite catalog/schema adaptation and the strict operator whitelist.
4. Implement Paimon snapshot, projection, predicate, split, and row conversion adapters.
5. Implement the local Pekko Streams executor, cancellation, timeout, and limits.
6. Add the Gateway Pekko backend, streamed result publication, lifecycle mapping, and feature-flag routing.
7. Verify against real temporary Paimon tables and run all existing Gateway, Runner, and Web tests.
8. Enable Pekko for PREVIEW in local Compose, document operation and rollback, then run end-to-end acceptance.

Each step is independently reviewable. The Flink behavior-preserving abstraction lands before the new backend, and Pekko routing remains disabled until its integration and end-to-end tests pass.

## Verification strategy

### Unit tests

- SQL parser and validator accept only the documented grammar and relational node shapes.
- Effective limits are injected and capped correctly.
- Calcite expressions translate to Paimon predicates or explicit residual predicates.
- Paimon logical types convert to deterministic JSON values, including nulls, decimals, dates, timestamps, binary values, arrays, maps, and rows that are in scope.
- Error mapping never leaks internal details.
- Admission, timeout, cancellation, and global row-limit behavior are deterministic.

### Integration tests

- Build append-only and primary-key Paimon tables in a temporary filesystem warehouse.
- Commit multiple snapshots and verify a query reads one selected snapshot consistently.
- Compare filter, projection, null, partition-pruning, and limit results with expected table contents.
- Verify primary-key merge/delete semantics are provided by Paimon rather than raw file enumeration.
- Exercise the internal HTTP protocol with streamed responses, slow consumers, cancellation, malformed requests, and interrupted connections.
- Verify temporary result cleanup and atomic publication in the Gateway.
- Verify backend routing and lifecycle transitions with the Pekko service and with the Flink fallback.

### End-to-end acceptance

- Start PostgreSQL, the Gateway, the Pekko query service, and a local Paimon warehouse without Kubernetes or Flink.
- Submit a supported PREVIEW query through the public API, poll it to FINISHED, and download the expected JSON result.
- Submit a `JOIN` and verify it is rejected before any Paimon split is opened.
- Cancel a running wide scan and verify no result is downloadable and readers terminate.
- Restart the query service during a query and verify the Gateway records a backend failure without publishing partial data.
- Switch the preview backend to Flink and verify the existing route remains available.
- Run the existing Gateway, QueryRunner, and Web test suites to detect regressions.

No claim of distributed fault tolerance, arbitrary SQL support, or production-scale export is made from unit or single-node integration evidence.

## Acceptance criteria

The first release is complete only when all of the following are demonstrated:

- A supported single-table query completes through the public Gateway API without Flink or Kubernetes running.
- Returned rows and types match the committed contents of the selected Paimon snapshot.
- Projection, supported predicates, partition pruning, and limit reach the Paimon scan where applicable.
- Unsupported relational operators fail before scan execution with `UNSUPPORTED_SQL`.
- The engine does not call `collect()` or buffer the entire result; slow-consumer and bounded-memory tests demonstrate backpressure.
- Timeout, cancellation, row, split, parallelism, and service-concurrency limits are enforced.
- Partial results are not published after failure or cancellation.
- Existing public APIs, authorization, audit, signed downloads, and Flink fallback continue to pass their tests.
- The service runs from an executable JAR with external configuration.
- The `pekko-reference` repository has not been modified or added as a build dependency.

## Risks and mitigations

| Risk | Mitigation |
|---|---|
| Calcite and Paimon type systems diverge | Centralize type mapping and test every supported type with real Paimon tables |
| Raw file reading produces wrong snapshot or primary-key results | Require Paimon Catalog/TableScan/TableRead APIs; never enumerate data files directly |
| A SQL feature silently falls back to inefficient local behavior | Strict physical-node whitelist and explicit residual-expression limits |
| Wide scans consume excessive resources | Mandatory effective row limit, split cap, timeout, admission control, and bounded parallelism |
| Gateway/service disconnect publishes corrupt data | Temporary write, checksum while streaming, atomic publication only on successful end-of-stream |
| New engine regresses existing users | Per-intent feature flag and retained Flink fallback |
| `pekko-reference` changes underneath this project | No source or snapshot dependency; integrate only through a versioned protocol later |

## Deferred evolution

After the single-node path is correct and measured, evolution can proceed in separate reviewed increments:

1. Arrow record batches for lower serialization cost.
2. Aggregate operators that do not require shuffle, then partitioned aggregation.
3. Sort and exchange operators.
4. Hash join with explicit memory and spill policy.
5. Serializable stage/task plans and remote split workers implemented by `pekko-reference`.
6. Worker heartbeats, retries, speculative execution, and checkpoint/recovery semantics.
7. Pekko-based CSV/Parquet export and final removal of the Flink backend.

These capabilities are not prerequisites for a useful, stable Paimon preview service and are intentionally absent from the first implementation plan.
