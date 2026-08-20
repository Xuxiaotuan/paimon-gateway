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
| Gateway unit/integration | `mvn -f gateway-api/pom.xml clean verify` | 194/194 tests passed; 0 failed, 0 errors, 0 skipped | Java 17 compilation, H2 PostgreSQL-mode migrations V1–V11, controller/store/state-machine/policy/audit/result/Flink-adapter behavior covered by the Gateway suite |
| QueryRunner unit | `mvn -f query-runner/pom.xml clean verify` | 10/10 tests passed; 0 failed, 0 errors, 0 skipped | Java 17 compilation, Preview/Export writers, runtime metadata execution, callback failure ordering |
| Vertical acceptance | `mvn -f gateway-api/pom.xml verify -Dtest=FullProjectAcceptanceIT` | 1/1 scenario passed | The full locally testable HTTP/persistence flow described below |
| Web unit/component | `npm --prefix web test -- --run` | 11 files, 111/111 tests passed | Authentication, routing, metadata, SQL workbench, job, policy, audit, and dashboard client behavior |
| Web build | `npm --prefix web run build` | 68 modules transformed; production bundle built | TypeScript checking and Vite production bundling |
| Web production dependencies | `npm --prefix web --registry=https://registry.npmjs.org audit --omit=dev` | 0 vulnerabilities reported | npm production dependency advisory result at execution time; it is not a source-code or container scan |
| Deployment static | `infra/scripts/verify-deployment.sh` | passed | Compose rendering, Kustomize rendering, required mounts/security settings, secret-reference and proxy constraints; no cluster apply |
| Gateway artifact | `jar tf ...gateway-api...jar` | `BOOT-INF/classes/` present | Spring Boot executable JAR structure |
| QueryRunner artifact | `jar tf ...query-runner...jar` | `QueryRunner.class` present in the shaded artifact | Runner fat-JAR entry class packaging |
| Live-gate negative | `infra/e2e/live-gates-test.sh` | 4 refusal cases passed | Default, missing-target, production-like target, and incorrect-confirmation paths fail before HTTP or Kubernetes calls |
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
- explicit `E2E_KUBE_CONTEXT` and non-default `E2E_NAMESPACE`;
- an HTTP(S) Gateway endpoint and bootstrap credentials;
- explicit catalog, schema, and table identifiers;
- exact confirmation `RUN LIVE E2E context=<resolved-context> namespace=<namespace>`.

Targets with `prod` or `production` markers and Kubernetes default/system namespaces are refused. Before live API calls, the script prints the exact context, namespace, query/CR effects, and cleanup behavior. It uses bounded polling and best-effort cancellation of only query IDs it created. It never installs CRDs/operators, applies manifests, creates namespaces/PVCs, or changes cluster-wide resources.

Negative gates were executed; the positive live path was not.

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
