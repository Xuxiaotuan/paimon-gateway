# Full project acceptance — 2026-08-20

## Verdict

The deterministic local acceptance tier passed. It verifies the locally testable Gateway, QueryRunner, Web, deployment-manifest, packaging, and vertical API contracts described below. It does **not** prove that the system is deployed, production-ready, or compatible with a particular live Kubernetes/Flink/PostgreSQL/RWX environment.

Live infrastructure execution was not authorized or run in this task and remains `external_blocked`.

## Reproducible entrypoint

From the repository root, with Java 17, Docker Compose, `kubectl`, Node/npm, `jq`, and `rg` available:

```bash
infra/e2e/full-stack-smoke.sh
```

The final run exited successfully and printed:

```text
Deterministic local acceptance completed; live infrastructure remains unexecuted.
```

The default entrypoint ran these checks without applying Kubernetes resources, changing the active context, starting Compose services, or running live E2E:

```bash
mvn -f gateway-api/pom.xml clean verify
mvn -f query-runner/pom.xml clean verify
mvn -f gateway-api/pom.xml verify -Dtest=FullProjectAcceptanceIT
npm --prefix web ci
npm --prefix web test -- --run
npm --prefix web run build
npm --prefix web --registry=https://registry.npmjs.org audit --omit=dev
infra/scripts/verify-deployment.sh
infra/e2e/live-gates-test.sh
jar tf gateway-api/target/gateway-api-1.0.0-SNAPSHOT.jar
jar tf query-runner/target/query-runner-1.0.0-SNAPSHOT.jar
git diff --check
```

The entrypoint also scans runtime source and deployment files for committed private keys, AWS access-key-shaped values, literal bearer JWTs, and developer-local absolute paths.

## Evidence by tier

| Tier | Command or boundary | Result | What the result supports |
|---|---|---:|---|
| Gateway unit/integration | `mvn -f gateway-api/pom.xml clean verify` | 208/208 tests passed; 0 failed, 0 errors, 0 skipped | Java 17 compilation, H2 PostgreSQL-mode migrations V1–V11, callback/result transaction rollback, partition-predicate enforcement, download integrity, controller/store/state-machine/policy/audit/result/Flink-adapter behavior |
| QueryRunner unit | `mvn -f query-runner/pom.xml clean verify` | 18/18 tests passed; 0 failed, 0 errors, 0 skipped | Java 17 compilation, typed Parquet/Preview writers, runtime metadata execution, stable callback replay and failure ordering |
| Vertical acceptance | `mvn -f gateway-api/pom.xml verify -Dtest=FullProjectAcceptanceIT` | 1/1 scenario passed | The full locally testable HTTP/persistence flow described below |
| Web unit/component | `npm --prefix web test -- --run` | 11 files, 116/116 tests passed | Authentication, routing, metadata, SQL workbench result-publication races, job, policy, audit, and dashboard client behavior |
| Web build | `npm --prefix web run build` | 68 modules transformed; production bundle built | TypeScript checking and Vite production bundling |
| Web production dependencies | `npm --prefix web --registry=https://registry.npmjs.org audit --omit=dev` | 0 vulnerabilities reported | npm production dependency advisory result at execution time; it is not a source-code or container scan |
| Deployment static | `infra/scripts/verify-deployment.sh` | passed | Compose rendering, Kustomize rendering, required mounts/security settings, secret-reference and proxy constraints; no cluster apply |
| Gateway artifact | `jar tf ...gateway-api...jar` | `BOOT-INF/classes/` present | Spring Boot executable JAR structure |
| QueryRunner artifact | `jar tf ...query-runner...jar` | `QueryRunner.class` present in the shaded artifact | Runner fat-JAR entry class packaging |
| Live-gate network acceptance | `infra/e2e/live-gates-test.sh` | 26 refusal/race cases and 1 complete local flow passed | A real loopback HTTP server and OS-assigned TCP proxy verify target gates, binding-log ownership, PID/readiness races, complete API flow, local absolute-download rewriting, and cleanup without contacting a cluster |
| Scoped hygiene | secret/token/path scan and `git diff --check` | passed | No matched high-risk literals/local paths in runtime/deployment scope; no whitespace errors |

No container image was started and no image-runtime health evidence was produced in this task. Deployment checks above are static, not runtime evidence.

## Automated vertical acceptance coverage

`FullProjectAcceptanceIT` uses the real Spring HTTP/security filters, Flyway migrations and JDBC stores against H2 in PostgreSQL mode. Gravitino is represented by WireMock, Flink submission/cancellation by a deterministic fake, and result storage by a temporary local `file://` root.

The scenario verifies:

- bootstrap login and JWT-derived trusted tenant/requester identity; forged authority headers and login fields cannot replace verified claims;
- unauthenticated API rejection, tenant-filtered catalogs/schemas/tables, and removal of resources outside policy scope;
- query list isolation for both another requester in the same tenant and another tenant;
- runtime metadata cache miss as `PENDING`, existing server-only runtime job execution, result publication, and subsequent `READY` response;
- Preview submit, status progression, bounded JSON result publication, signed download authorization, and downloaded content;
- Export submission and nonterminal cancellation;
- cancellation cleanup deletes only the issued result prefix and preserves an adjacent path;
- simulated Flink cleanup failure leaves durable `CANCEL_PENDING`, keeps the query terminal, and succeeds through the existing recovery path after retry delay;
- submission, callback, download, and cancellation audit events; audit tenant isolation and numeric-literal masking.

The test does not add a production endpoint, a second query status model, or a fake production-only API. Generated test credentials and tokens are held in memory and MockMvc failure printing is disabled.

## Live entrypoint and fail-closed gates

`infra/e2e/preview-export-cancel.sh` is the live non-production flow. It is not run by default. Live execution requires all of:

- `LIVE_E2E=true`;
- explicit `E2E_KUBE_CONTEXT` and `E2E_NAMESPACE`, each containing one of `dev`, `development`, `stage`, `staging`, `test`, `qa`, `sandbox`, or `local` as a delimited marker;
- explicit `E2E_GATEWAY_SERVICE` and numeric `E2E_GATEWAY_SERVICE_PORT`, plus bootstrap credentials;
- explicit catalog, schema, and table identifiers;
- exact confirmation `RUN LIVE E2E context=<resolved-context> namespace=<namespace> service=<service>:<port> actions=preview,export,cancel,audit`.

Any case-insensitive occurrence of `prod` (including `prod01`, `production01`, and mixed-case forms) is refused, as are default/system namespaces and targets without an explicit non-production marker. There is no override; consequently a name containing the literal substring `nonprod` is also refused by the stronger production-marker rule.

The script does not accept `GATEWAY_BASE_URL` or a caller-selected `E2E_LOCAL_PORT` in live mode. It resolves the configured Service only with `kubectl --context <context> -n <namespace>`, verifies the configured port is exposed, and invokes `kubectl port-forward --address 127.0.0.1 service/<service> :<remote-port>`. Kubectl therefore owns OS-level local-port selection.

The script waits boundedly for exactly one `Forwarding from 127.0.0.1:<port> -> <remote-port>` log line, validates the parsed port range, and rejects missing, ambiguous, malformed, non-loopback, or wrong-destination bindings. It verifies the port-forward job is still running before readiness and immediately after a successful readiness response. Only then is the local Gateway origin constructed and credential-bearing calls permitted. Login and all query/download operations use that origin; absolute signed-download URLs are reduced to their validated Gateway path and fetched through the same local binding. The cleanup trap cancels only query IDs created by the script, waits for port-forward termination, and removes local temporary files.

Before live API calls, the script prints the exact context, namespace, Service, local binding, query/CR effects, and cleanup behavior. It uses bounded polling and never installs CRDs/operators, applies manifests, creates namespaces/PVCs, or changes cluster-wide resources.

The gate test runs the real shell entrypoint against a real local HTTP server and a fake-kubectl process whose port-forward command creates an OS-assigned loopback TCP proxy. It exercises login, identity, metadata, Preview status/download, Export cancellation/status, audit, and cleanup; every HTTP request is asserted at that bound server. It also proves port-forward termination and temporary-file cleanup on success and failure. Unknown kubectl invocations fail. This is local transport evidence only: the positive path against a real cluster was not run.

## `external_blocked`

The following evidence was not produced because no authorized non-production target and credentials were supplied:

- live Kubernetes API and Flink Operator CR creation/status/cancellation;
- real Gravitino catalog discovery;
- real PostgreSQL migrations, multi-replica locking, `SKIP LOCKED`, and restart recovery;
- real RWX volume mount identity and cross-pod result visibility;
- deployed Gateway/Web ingress, TLS, browser, NetworkPolicy, ServiceAccount/RBAC, and signed-download behavior;
- container image startup and runtime health checks.

These items remain `external_blocked`; none is inferred from H2, WireMock/fake, static manifest rendering, or artifact inspection.

## Residual risks

- H2 PostgreSQL mode does not reproduce every PostgreSQL transaction, lock, planner, type, and DDL behavior.
- The deterministic Flink fake checks Gateway lifecycle contracts but not Operator reconciliation timing or real Session/Application resource semantics.
- Local `file://` results do not prove RWX storage consistency, permissions, latency, or failure behavior across nodes.
- Dependency audit results are time-sensitive and do not cover Java transitive dependencies, OS packages, container layers, or supply-chain provenance.
- QueryRunner shade output reports overlapping dependency resources/classes; the artifact and tests pass, but this remains packaging noise to monitor.
