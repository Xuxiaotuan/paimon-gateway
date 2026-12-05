# Task8 Production Lifecycle Integration Design

## Goal

Close the Task8 production-integration gaps without adding a second execution path: Spring submission must create real Fabric8 Flink resources, the Gateway and Runner must share one runtime/result contract, completed result access must survive process restarts and revocation, and public lifecycle APIs must exercise those same components.

## Runtime and Flink wiring

`QuerySubmissionService` depends on the single `com.company.paimon.gateway.flink.FlinkJobGateway` interface. Production Spring configuration constructs `Fabric8FlinkJobGateway` with the configured namespace, Gateway base URI, result-storage settings, and a real Fabric8 `KubernetesClient`; tests may replace only the client or gateway at the external boundary. The existing constructor that silently creates a no-op gateway is removed.

The runtime descriptor is the server-issued protocol. It contains `queryId`, `attempt`, `intent`, SQL/catalog/schema, configured `metalake`, `exportFormat`, Gravitino URL, an absolute result-prefix URI, callback URI, row limit, and job token. Export format defaults to CSV and is restricted to CSV or PARQUET. Fabric8 job arguments also carry query identity and callback URI, so the Runner can report `FAILED` when descriptor HTTP or JSON parsing fails before a descriptor exists.

## Result path and storage contract

`ResultPathFactory` resolves a tenant/query/attempt prefix beneath one configured absolute base URI. The MVP production adapter supports a shared `file:` URI and rejects path escape. Runner output names are deterministic: Preview writes `data.json`; Export writes `data.csv` or `data.parquet`. Application jobs mount the configured PVC at the same filesystem path represented by the result base URI. This absolute URI contract is storage-scheme-neutral; adding an object-store adapter later does not change descriptors, callbacks, or database rows.

## Result persistence and callbacks

Flyway migration V2 creates `query_result` for validated metadata and `query_result_revocation` for durable cancellation tombstones. A JDBC repository replaces the in-process map. A FINISHED callback may contain result URI and format; after the state transition is accepted, the Gateway validates that the expected shared file exists under the issued prefix, computes size and SHA-256, and inserts metadata only if no revocation tombstone exists. Duplicate callbacks remain idempotent through the existing transition event handling.

Signed grants use an HTTP download URI. Both grant issuance and token consumption read current database state, enforcing tenant/requester ownership, result expiry, token expiry, and revocation after restart.

## Cancellation and API behavior

Authenticated callers use the existing trusted request context. `POST /api/queries/{queryId}/cancel` authorizes ownership, durably revokes result access first, then attempts CR deletion and exact-prefix deletion. Prefix deletion still runs when CR deletion fails; combined failures retain the CR failure and attach later cleanup failures as suppressed exceptions.

`GET /api/queries/{queryId}/download` authorizes ownership and returns a short-lived HTTP grant. `GET /api/query-results/download?token=...` verifies the signature and current database row before streaming the file.

## Verification

JDK 17 tests cover descriptor field parity, descriptor-fetch FAILED callback, absolute result paths, ApplicationJob shared-volume configuration, JDBC persistence and restart/revocation behavior, cleanup ordering/failure continuation, authorization, cancellation/download controllers, and a Spring lifecycle integration test that uses HTTP/controller entry points plus a real `Fabric8FlinkJobGateway` against a mock Kubernetes API. No live Kubernetes-cluster verification is claimed.
