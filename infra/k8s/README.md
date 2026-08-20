# Kubernetes deployment package

This directory is a Kustomize base for the `paimon-gateway` namespace. It requires:

- Flink Kubernetes Operator with `flink.apache.org/v1beta1` CRDs.
- An ingress-nginx controller whose namespace is named and labelled `ingress-nginx`.
- A default StorageClass that supports `ReadWriteMany` for `paimon-query-results`.
- Registry access to `paimon-gateway-api:1.0.0`, `paimon-gateway-web:1.0.0`,
  `paimon-query-runner:1.0.0`, and `paimon-gravitino:1.2.0` after replacing
  those local image names in an environment-specific overlay.

The manifests intentionally do not contain Secret values. Before applying them,
an external secret manager or an operator must create `paimon-gateway-secrets` in
the namespace with these keys:

- `postgres-password`
- `jwt-secret` (at least 32 UTF-8 bytes)
- `job-token-secret`
- `result-signing-secret`
- `bootstrap-password`

The TLS controller or external secret manager must also create the
`paimon-gateway-tls` TLS Secret. For a disposable non-production environment,
the equivalent imperative commands are:

```bash
kubectl -n paimon-gateway create secret generic paimon-gateway-secrets \
  --from-literal=postgres-password=... \
  --from-literal=jwt-secret=... \
  --from-literal=job-token-secret=... \
  --from-literal=result-signing-secret=... \
  --from-literal=bootstrap-password=...

kubectl -n paimon-gateway create secret tls paimon-gateway-tls \
  --cert=path/to/tls.crt --key=path/to/tls.key
```

Change the public host in `configmap.yaml` and `ingress.yaml` together. Production
should replace the included single-instance PostgreSQL StatefulSet with managed
or HA PostgreSQL. Gravitino 1.2.0 uses its embedded H2 metadata store here and
persists `/root/gravitino/data`; production should validate and migrate to an
externally managed backend before relying on this base.

Render and statically verify without changing a cluster:

```bash
kubectl kustomize infra/k8s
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
