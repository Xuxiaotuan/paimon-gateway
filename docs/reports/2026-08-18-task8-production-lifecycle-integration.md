# Task8 Production Lifecycle Integration Report

## Status

Implemented the approved minimal lifecycle design as one integrated change. Spring now submits through the real Fabric8 gateway; Gateway and Runner share the runtime/result descriptor contract; result metadata and revocation are durable JDBC records; cancellation revokes before Flink and storage cleanup; and authorized cancellation/download APIs are covered through HTTP-to-Fabric8 contract tests.

## Delivered

- Replaced the production no-op submission path with `Fabric8FlinkJobGateway` Spring wiring and one shared `FlinkJobGateway` interface.
- Added `intent`, configured `metalake`, and `exportFormat` to the runtime descriptor and Runner model. Launch arguments carry enough signed identity for descriptor-fetch or parse failures to send a `FAILED` callback.
- Defined one absolute result-prefix URI contract with deterministic `data.json`, `data.csv`, and `data.parquet` names. Preview session pods and export ApplicationJobs mount the configured shared-result PVC at the matching path.
- Added Flyway V2 tables for result metadata and durable revocation tombstones. Completion callbacks validate the issued path, record size/checksum/expiry, and reject publication after revocation.
- Added owner-authorized download-grant, streamed-download, and cancellation APIs. Grant consumption rechecks persisted expiry/revocation state.
- Ordered cancellation as durable revocation, Flink CR deletion, then exact-prefix deletion. Prefix cleanup still executes after a CR deletion failure and preserves combined failure details.
- Reworked lifecycle acceptance tests to submit and call back over HTTP and to exercise the production Spring service graph plus the real Fabric8 gateway against a mock Kubernetes API.

## JDK 17 verification

JDK: `/Users/xujiawei/Library/Java/JavaVirtualMachines/ms-17.0.14/Contents/Home` (`17.0.14`).

- `./infra/e2e/preview-export-cancel.sh` — PASS
  - Gateway unit/integration tests: 66 run, 0 failures, 0 errors.
  - Runner tests: 8 run, 0 failures, 0 errors.
  - `QueryLifecycleIT`: 2 run, 0 failures, 0 errors. This starts the real Spring HTTP stack, applies Flyway V1/V2, and sends Fabric8 create/delete calls to a WireMock Kubernetes API.
- `mvn -f gateway-api/pom.xml package -DskipTests` — PASS.
- `mvn -f query-runner/pom.xml package -DskipTests` — PASS; the existing shaded dependency-overlap warnings remain non-fatal.
- Final `git diff --check` — PASS.

## External gaps

No live Kubernetes, Flink Operator/session cluster, Gravitino, PostgreSQL, PVC/RWX storage, or object-storage service was verified. The acceptance test uses WireMock for the Kubernetes API, H2 in PostgreSQL mode for migrations, and a local `file:` directory as the shared-volume boundary. The URI/database contract can support a later object-storage adapter, but this MVP production adapter intentionally implements only shared `file:` storage.
