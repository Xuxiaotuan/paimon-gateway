# Kubernetes deployment package

This directory is a Kustomize base for the `paimon-gateway` namespace. It requires:

- Flink Kubernetes Operator with `flink.apache.org/v1beta1` CRDs.
- An ingress-nginx controller whose namespace is named and labelled `ingress-nginx`.
- A default StorageClass that supports `ReadWriteMany` for `paimon-query-results`.
- Registry access to `paimon-gateway-api:1.0.0`, `paimon-gateway-web:1.0.0`,
  `paimon-query-runner:1.0.0`, `paimon-pekko-query-server:1.0.0`, and
  `paimon-gravitino:1.2.0` after replacing
  those local image names in an environment-specific overlay.

The manifests intentionally do not contain Secret values. Before applying them,
an external secret manager or an operator must create `paimon-gateway-secrets` in
the namespace with these keys:

- `postgres-password`
- `jwt-secret` (at least 32 UTF-8 bytes)
- `job-token-secret`
- `result-signing-secret`
- `bootstrap-password`
- `pekko-service-token`

The TLS controller or external secret manager must also create the
`paimon-gateway-tls` TLS Secret. For a disposable non-production environment,
the equivalent imperative commands are:

```bash
kubectl -n paimon-gateway create secret generic paimon-gateway-secrets \
  --from-literal=postgres-password=... \
  --from-literal=jwt-secret=... \
  --from-literal=job-token-secret=... \
  --from-literal=result-signing-secret=... \
  --from-literal=bootstrap-password=... \
  --from-literal=pekko-service-token=...

kubectl -n paimon-gateway create secret tls paimon-gateway-tls \
  --cert=path/to/tls.crt --key=path/to/tls.key
```

Change the public host in `configmap.yaml` and `ingress.yaml` together. Production
should replace the included single-instance PostgreSQL StatefulSet with managed
or HA PostgreSQL. Gravitino 1.2.0 uses its embedded H2 metadata store here and
persists `/root/gravitino/data`; production should validate and migrate to an
externally managed backend before relying on this base.

The base deliberately keeps `GATEWAY_EXECUTION_PREVIEW_BACKEND=flink` and
`PEKKO_ENABLED=false`. An environment overlay may route new PREVIEW work to
Pekko only after it supplies the same `pekko-service-token` to Gateway and Query
Server, prepares the `paimon-warehouse` PVC or an object-store catalog, narrows
the Query Server egress policy to the real catalog/warehouse endpoints, and
sets both `GATEWAY_EXECUTION_PREVIEW_BACKEND=pekko` and `PEKKO_ENABLED=true`.
The Query Server mounts the warehouse read-only, exposes only ClusterIP port
8091, and never mounts the Gateway/Runner result PVC.

The two checked-in rollback examples are siblings of the base so Kustomize can
render them without an ancestor cycle:

- `infra/k8s-overlays/pekko-rollback-stage-1`: new PREVIEW work uses FLINK, but
  `PEKKO_ENABLED=true`; it retains the PQS deployment, token reference, base URL,
  owner lease, and recovery settings so persisted PEKKO attempts can finish,
  fail, or be cancelled.
- `infra/k8s-overlays/pekko-rollback-stage-2`: only after the database reports
  zero active PEKKO attempts, it sets `PEKKO_ENABLED=false`, removes the Gateway
  and PQS deployment token references, and scales the example PQS deployment to
  zero.

Neither overlay contains a Secret value. If Pekko is disabled while active
PEKKO attempts remain in PostgreSQL, Gateway startup must fail rather than
silently abandoning them.

Pekko results are published by Gateway under its dedicated UID 10001. Do not
grant untrusted workloads that UID or access to `/results`; the macOS/JDK 17
fallback checks cannot fully eliminate a malicious same-UID rename race.

## OrbStack Pekko-only development overlay

`infra/k8s-overlays/orbstack-pekko` removes the Flink custom resources, Ingress,
TLS and Flink RBAC from the base. It runs one Gateway replica with RWO result and
warehouse PVCs, enables Pekko PREVIEW, and exposes services only as ClusterIP.
It is a single-node development/acceptance profile, not a production overlay.

Static verification does not modify the cluster:

```bash
infra/e2e/orbstack-pekko-overlay-test.sh
kubectl apply --dry-run=client -k infra/k8s-overlays/orbstack-pekko
```

The live script refuses every context except `orbstack`, refuses a pre-existing
namespace without `paimon-gateway.io/orbstack-managed=true`, builds the current
Gateway/Pekko artifacts, creates random database/JWT/job/result/bootstrap values
outside Kustomize, applies the overlay, and verifies real Paimon reads, rejection, cancellation, PQS and
Gateway replacement, PVC persistence, and allowed/denied NetworkPolicy probes:

```bash
infra/e2e/orbstack-pekko.sh
kubectl -n paimon-gateway port-forward svc/gateway-web 18080:8080
```

On success the namespace is deliberately retained. Deleting it also deletes
its PostgreSQL, warehouse, Gravitino and result PVC data; do so only after an
explicit destructive-action decision:

```bash
kubectl delete namespace paimon-gateway
```

The service token is the intentionally fixed Task 10 local-test token required
by the default-off read-delay hook. It is not a production credential; the hook,
token and this overlay must never be used in a shared or production environment.

Render and statically verify without changing a cluster:

```bash
kubectl kustomize infra/k8s
kubectl kustomize infra/k8s-overlays/pekko-rollback-stage-1
kubectl kustomize infra/k8s-overlays/pekko-rollback-stage-2
kubectl kustomize infra/k8s-overlays/orbstack-pekko
infra/scripts/verify-deployment.sh
```

Client dry-run of standard resources can be performed file-by-file. Dry-running
the complete rendered stream requires the Flink CRD to be installed:

```bash
kubectl apply --dry-run=client -k infra/k8s
```

The Gateway's scoped Job Token is passed in Flink custom-resource arguments.
Therefore, access to read `FlinkSessionJob` and `FlinkDeployment` objects must
remain limited to the Gateway and cluster operators. The supplied Gateway Role
has no Secret read and no wildcard permissions.
