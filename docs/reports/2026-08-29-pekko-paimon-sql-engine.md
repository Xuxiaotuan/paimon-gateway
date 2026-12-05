# Pekko Paimon SQL Engine evidence — 2026-08-30

## Verdict

Task 10 Completion Contract: `passed` locally. Deterministic cumulative smoke: `passed`.
OrbStack Pekko-only Kubernetes evidence: `passed` locally. Production-cluster evidence: `external_blocked`.

The public Gateway → Pekko → real filesystem Paimon → signed-download E2E passed against the final
current worktree represented by Task 9 package 40, without Flink or Kubernetes. Fixture idempotency, deterministic active-query
fault injection, reproducible Pekko images, architecture diagrams, the v1 response contract,
delivery-roadmap boundaries, and the final Task 9 rollback/upgrade contract are also locally verified.
The first cumulative smoke found one deterministic Task 9 recovery-test failure. That failure and its
isolated reproduction remain historical RED evidence. The final Task 9 correction proves Recovery
9/9, combined saturation 10/10, focused 125/125 and clean Gateway 307/307, each with one conditional
skip; the final current-artifact Task 10 public E2E also passed. No Task 10 code crossed into the
Gateway fix.

The checked-out Gateway artifact was subsequently deployed to the local `orbstack` Kubernetes
context through the Pekko-only overlay. The final run used Gateway JAR SHA-256
`cb9a15d29cdb8a8c06e0b9174bd11e1dc4fad6b752d7ae197df3935ee3ae0b3c` and passed real Paimon
PREVIEW/download, JOIN rejection, active cancellation, causal PQS pod-loss failure and recovery,
Gateway pod replacement with PostgreSQL/result persistence, and CNI allow/deny probes. The
namespace was intentionally retained for inspection.

## TDD and correction evidence

| Phase | Command or observation | Result |
| --- | --- | --- |
| RED | `bash -n infra/scripts/verify-deployment.sh && bash infra/scripts/verify-deployment.sh` with the new schema-aware upgrade contract | exit 1: deployment manual lacked the executable Flyway/column probe |
| MUTATION RED | temporarily make the marked V12 query select `execution_owner` | verify exited 1 with the dedicated V12 absent-column diagnostic; mutation reverted |
| GREEN | same command after the documentation correction | both manuals expose the probe; V12 active queries use only existing backend/status columns and verification rejects `execution_owner` |
| RED | `bash infra/scripts/verify-deployment.sh` after adding dual-switch/rollback assertions | exit 1: stage-1 overlay was missing |
| RED | first overlay render from `infra/k8s/overlays/...` | exit 1: Kustomize detected a child-to-ancestor resource cycle |
| GREEN | `bash infra/scripts/verify-deployment.sh` with sibling overlays | base/stage-1/stage-2 routing, enablement, recovery, token, and PQS lifecycle assertions passed |
| GREEN | `kubectl kustomize infra/k8s` plus both rollback overlays | all three rendered successfully |
| RED | round-three helper regression executing the prior production payload | exit 1: symlink-to-regular marker was accepted as present |
| RED | rerun after marker ordering fix | exit 1: result payload still hard-coded `/results` instead of the controlled fixture root |
| RED | rerun after result-path injection | exit 1: container state/health helper was not yet shared with the tested production helper |
| RED | `bash infra/e2e/pekko-preview-helpers-test.sh` before adding the shared production helper | exit 1: helper source did not exist |
| RED | `bash infra/e2e/fixture-idempotency.sh` before fixture changes | exit 1: no exact pre-marker validation/skip contract |
| RED | focused `ServerSettingsSpec PaimonQueryExecutorSpec` before hook implementation | compile failure for the missing hook/settings/wiring |
| RED | `bash infra/scripts/verify-deployment.sh` after adding image constraints | exit 1: missing pure-JDK health probe |
| RED | two initial `docker build --no-cache --provenance=false` rounds | fixture `8ac59f... != a55b6f...`; runtime `2404c5... != 97ca47...` |
| RED | production Gateway image build used by the first public attempts | Docker-internal Maven Central requests returned HTTP 403; old images were rejected |
| GREEN | host JDK 17 offline build plus Task10 runtime-only image | final current-checkout JAR hash was verified against the temporary image label; public E2E scope remained unchanged |
| RED | current-artifact public E2E diagnostics | complete service logs isolated cold Gateway startup and zstd JNI extraction to noexec `/tmp` |
| GREEN | bounded health wait plus architecture-specific zstd JNI in read-only `/app/native` | supported/JOIN/cancel paths reached their public assertions |
| RED | graceful Query Server stop causal check | Docker `FinishedAt` and Gateway failure ordering was not deterministic |
| GREEN | exact-container SIGKILL, exit 137, and SQL timestamptz transition assertion | service-stop failure was causally ordered and unique |
| GREEN | `bash -n infra/scripts/verify-deployment.sh infra/e2e/fixture-idempotency.sh infra/e2e/pekko-preview.sh infra/e2e/full-stack-smoke.sh` | exit 0 |
| GREEN | `bash infra/scripts/verify-deployment.sh` | rendered Compose/Kustomize and image/source security contracts passed |
| GREEN | `bash infra/e2e/pekko-preview-helpers-test.sh` | fake Compose executed the exact production payload; real temp fixtures, symlink rejection, permission-denied find, Compose failure, and strict health/inspect cases passed |
| GREEN | `kubectl kustomize infra/k8s >/dev/null` | exit 0 |
| GREEN | `bash infra/e2e/fixture-idempotency.sh` | retained volume stayed at `records=3`, `wide_records=256`, `splits=256`; unmarked non-empty volume rejected |
| GREEN | Query Server `sbt -batch test` under JDK 17 | 162/162, 15 suites, 0 failures/aborts |
| GREEN | final two clean fixture/runtime builds | each target produced the same image ID in both rounds |
| GREEN | scoped `git diff --check` | exit 0 |
| GREEN | final `bash infra/e2e/pekko-preview.sh` after Task 9 package 40 | 54.08 s, exit 0; final JAR/image provenance, supported result, JOIN rejection, active cancel cleanup, causal stop failure, cleanup audit all passed |
| HISTORICAL RED | first `bash infra/e2e/full-stack-smoke.sh` | 305 Gateway tests, 1 Task 9 recovery-test failure; exact isolated rerun failed again |
| TASK 9 GREEN | final package 40 before current-artifact E2E | Recovery 9/9; combined saturation 10/10; focused 125/125 and clean Gateway 307/307, each with 1 conditional skip |
| GREEN | prior complete `bash infra/e2e/full-stack-smoke.sh` rerun | exit 0 in 191.10 s; Gateway 306, Runner 18, Pekko 162, acceptance 1, Web 116, all failures/errors zero |
| GREEN | final `bash infra/scripts/verify-deployment.sh` and Kustomize/static checks | helper, base/stage overlays, shell syntax, and diff checks passed |
| RED | first OrbStack fixture Job | `OutOfMemoryError: Java heap space` while creating `wide_records`; the 1 GiB container's default heap was insufficient |
| GREEN | fixture contract plus `JAVA_TOOL_OPTIONS=-Xms256m -Xmx768m` | fixture completed and reported validated data on the recreated warehouse PVC |
| RED | first post-restart allowed NetworkPolicy probe | transient `Connection refused`; concurrent Kubernetes readiness events also showed local-node timeouts |
| GREEN | three repeated allowed and three denied diagnostics | allowed 3/3 returned HTTP 200; denied 3/3 were blocked; the script gained bounded allowed-only retries and probe logs |
| HISTORICAL GREEN | first complete `infra/e2e/orbstack-pekko.sh` | exit 0, but later independent review found context-cleanup, marker/result and denied-probe false-positive paths plus stale fixture Job reuse |
| REVIEW RED | independent OrbStack deployment review | `CHANGES_REQUIRED`: one HIGH and five MEDIUM/LOW findings covering scope ownership, exact probe semantics, fixture rerun/image binding, egress and secret argv exposure |
| GREEN | guard/probe/overlay/deployment regressions | fake wrong-context/unowned-namespace tests, exact production payload tests, narrowed rendered NetworkPolicy and deployment verifier all passed |
| RED | first strict rerun at Gateway replacement | Deployment aggregate status was stale and returned before the replacement Pod became Ready |
| GREEN | final strict `infra/e2e/orbstack-pekko.sh` | exit 0; retained fixture reran unchanged with current imageID, supported PREVIEW, JOIN contract, identity/health-bound cancel, causal PQS recovery, exact Gateway replacement persistence and allowed→denied→allowed NetworkPolicy enforcement all passed |
| REVIEW RED | focused post-E2E download review | production curl used a protected config, but the static regression could still accept a future signed URL in argv |
| GREEN | production-helper fake-curl regression | executable test observed mode `0600`, sentinel JWT/URL only in the config, exactly `--config <path>` in argv, and an empty config after the call |
| REVIEW GREEN | final independent OrbStack review | `APPROVED`; all prior HIGH/MEDIUM/LOW findings are closed |

## Artifacts and image evidence

Locally resolved base RepoDigests, obtained from Docker pull/inspect rather than web search:

- JDK `eclipse-temurin@sha256:47d330891da01c4b17fb6af5018d9a7bad33f7a252a91dde890c10d4de5ebd33`;
- JRE `eclipse-temurin@sha256:e90fd2b084488c0ffdd22610d44c1579e63b585c7fb83489fd815c0dc5b4e1f7`.

Final reproducibility commands used `--no-cache --provenance=false` for each target twice. A fixed
`SOURCE_DATE_EPOCH` and one normalized final filesystem COPY remove creation/parent-directory metadata
variance:

- fixture A/B image ID: `sha256:63da2bc7bcd6178fa39527110d2faec0f659c47ac3161a90c5600620a864d03a`;
- runtime A/B image ID: `sha256:54ae505bda84c73aeacd0292a4ad6dbfe59d67da7c43b9184550e5a0df73532f`.

Both images run as `10003:10003`. Runtime exposes only `8091/tcp`, requires external
`/etc/paimon-query/application-prod.conf`, and uses `java -cp /app/health PekkoHealthProbe`; no runtime
apt/apk/curl/wget installation exists. The architecture-specific zstd JNI is copied from the assembly
to read-only `/app/native` and loaded with `ZstdNativePath`, preserving noexec `/tmp`. The verified
assembly is 172,892,807 bytes with SHA-256
`dcc9f802824673a2f603c0aa6401418f87908d216ce0fc50cfe234fbc912c4c5`.

Docker-internal Maven Central HTTP 403 prevented the production Gateway source-build Dockerfile from
resolving dependencies in this environment. The accepted local E2E path did not reuse an old image:
Microsoft JDK 17.0.14 clean-built the final current checkout JAR offline from existing cache, then a Task10-only Dockerfile
copied the preassembled runtime root into the pinned JRE base as UID 10001. The JAR SHA-256
`8fb4ffc310d00f1fa97a3f6995d731127f08a4eb32926554cee5b28c85ce947a` matched the temporary image
label; its successful-run image ID was
`sha256:f5fb0b0704b10a5db849b632ec35cad83410ed8a435304cc761a4edb2096f0be` before cleanup. Production
Gateway builds still require Maven Central or an approved mirror/cache; this local provenance path is
not a production image substitute.

## Fixture evidence

The fixture publishes `.paimon-gateway-fixture-v1` only after exact validation:

- database/table set: only `default.records` and `default.wide_records`;
- exact schemas, keys, bucket options, and `scan.max-splits-per-task`;
- `records`: latest snapshot 2 and rows `(1,alpha),(2,beta),(3,gamma)`;
- `wide_records`: latest snapshot 1, 256 deterministic unique rows, 256 planned splits.

A marker-bearing second short-lived container revalidated and skipped without append. After the marker
was intentionally removed, the same non-empty volume failed closed with a clear diagnostic and was not
destroyed or repaired automatically.

## Test-hook production isolation and causal E2E design

The hook is not an endpoint and is disabled by classpath defaults, normal Compose, and Kubernetes base.
Kubernetes has no hook environment override. Enabling requires the exact Task 10 confirmation, local
test token, tenant, table, filesystem catalog/warehouse, delay, and signal directory; any mismatch
fails startup. Full Query Server tests prove exact-gate rejection, first-row active signaling,
five-second shaping, reader/marker cleanup on cancellation, and unchanged disabled/non-designated
streams.

`infra/e2e/pekko-preview.sh` enables the hook only in its temporary unique Compose project. Cancel and
service-stop actions occur only after both Gateway `RUNNING` and the query/attempt marker emitted from
the real Paimon row stream. Before cancellation, the script captures the Compose container ID and
immediately inspects that ID as `running|healthy`. Cancellation then requires `CANCELLED`,
`failureCode=CANCELLED`, inactive marker, the same Compose ID, a second `running|healthy` inspection,
and no result files. Marker symlinks are rejected before regular-file testing. Marker and result
probes accept only explicit states from a successful Compose exec; permission, container, `find`,
exec, missing health, unhealthy state, and malformed-type failures remain fatal with stderr preserved.
The local fake executes the exact production `sh -c` payload against real temporary files and this
run observed the actual permission-denied `find` branch. Service
stop requires the container's exact `FinishedAt`, public
`FAILED/failureCode=FAILED` after that time, one persisted PEKKO `RUNNING→FAILED` transition within 20
seconds, and no result files before restarting Query Server. This replaces the rejected 1.51-second
timing assumption with observable causality.

## Completion-contract matrix

| Criterion | Current evidence | Status |
| --- | --- | --- |
| Public supported PREVIEW without Flink/Kubernetes | Isolated real run submitted, polled FINISHED, downloaded, and checked exact `columns/types/rows/truncated` | passed |
| Snapshot-correct rows/types | Exact two-snapshot fixture plus public current-artifact read/download | passed locally |
| Unsupported operator before split creation | Public JOIN failed with no result artifact | passed locally |
| Backpressure/bounded memory and limits | Query Server/Gateway component suites own these boundaries | passed locally |
| Cancellation and no partial output | Real-stream active marker, same healthy container before/after cancel, terminal CANCELLED, no `data.json/.part` | passed locally |
| Service-stop failure causality | Active marker, exact container SIGKILL/exit 137, later public FAILED and one persisted transition | passed locally |
| Flink fallback/existing APIs | Focused acceptance plus final clean cumulative smoke | passed locally |
| External JAR/config and deployment isolation | assembly, healthy container in fixture regression, static Compose/Kustomize | passed locally |
| OrbStack Kubernetes Pekko-only deployment | live RWO/PVC, CNI, Pod replacement, public API and real Paimon evidence | passed locally |
| `pekko-reference` untouched | no write targeted that repository | preserved |

## Deployment and security boundary

- Compose routes new PREVIEW to Pekko with `PEKKO_ENABLED=true`, an isolated test token, and a shared real filesystem warehouse.
  Query Server mounts the warehouse read-only and never mounts `/results`; Gateway alone owns the
  permission-isolated result root.
- Kubernetes base remains `FLINK + PEKKO_ENABLED=false`. An enabling environment overlay must supply
  the external token, warehouse/catalog access, exact endpoint policy, and explicitly select Pekko
  and enable its lifecycle components.
- The checked-in `orbstack-pekko` overlay is the constrained local example: it removes Flink/Ingress,
  uses one Gateway replica and RWO PVCs, creates no Secret manifest, and exposes only ClusterIP.
- New PREVIEW routing and historical PEKKO processing are independent. Rollback stage 1 is
  `preview-backend=flink, pekko.enabled=true` and retains PQS/token/base URL/backend/recovery. After
  active PEKKO reaches zero, stage 2 disables Pekko, removes both workload token references, and scales
  PQS to zero. The checked-in overlays contain no Secret values.
- Upgrade preflight executes Flyway-history and column-existence probes before choosing SQL. Without
  `execution_owner`, every active PEKKO row is V12 ownerless and must be drained/cancelled to zero by a
  verified V12-compatible control plane before migration; that query cannot reference the absent
  column. With V13 present, the ownerless query may use the column and the final Gateway fail-fasts on
  any row. Post-migration ownerless work requires an approved compatible-control-plane rollback,
  backup restore, or dedicated migration tool; manual status/owner/lease updates are prohibited.
- `pekko.enabled=false` with active PEKKO is also a startup error.
- PEKKO owner leases use database time as a fencing token. Scheduler/DB stalls may safely lose
  ownership, and recovery only processes expired work whose owner is non-null.
- NetworkPolicy permits Gateway → Query Server 8091 and Query Server → DNS/catalog only; filesystem
  warehouse access is a read-only PVC rather than network egress.
- On macOS/JDK 17 the pure-JDK publisher fallback cannot eliminate a malicious same-UID rename between
  identity checks and atomic move. Untrusted workloads must never share Gateway UID 10001 or result-root
  access. This remains an explicit residual risk.
- EXPORT and runtime metadata remain Flink-only.

## Final public evidence and remaining boundaries

The final `bash infra/e2e/pekko-preview.sh` run after Task 9 package 40 passed in 54.08 seconds with
exit 0. It recorded
`supported_preview=FINISHED`, exact v1 result fields, JOIN `FAILED` with no artifacts, active
`CANCELLED` on the same healthy Query Server container with no artifacts, and a service-stop `FAILED`
transition 2.864 ms after the exact container stop. Its cleanup audit found zero project containers,
networks, volumes, temporary Gateway images, and runtime roots. The complete log SHA-256 is
`9e834314b7c519a6eb85ed97c5d8476242699f728b798dcec09cc4534bc75feb`.

The first `bash infra/e2e/full-stack-smoke.sh` failed at Task 9-owned
`PekkoStatusRecoveryTest.capacityPermitsBoundClaimsAndRenewalsToTheProductionExecutorAndEventuallyDrain101`
(305 tests, 1 failure), and the exact test failed again under host JDK 17 offline. Those logs are
retained as historical failure evidence. Task 9 subsequently proved Recovery 9/9, combined
saturation 10/10, focused 125/125 and clean Gateway 307/307, each with one conditional skip. The prior
Task 10 complete smoke rerun passed in 191.10 seconds, with Gateway 306 tests (1 conditional
skip), Runner 18, Pekko 162, FullProjectAcceptanceIT 1 and Web 116 all at zero failures/errors. The
final smoke log SHA-256 is
`a03d2c27539037cf3a36888ea824c909411e5e83fa077637f3fa8e7d6b2b7da2`.

The final package-40 Gateway artifact is independently bound to the public E2E by JAR SHA-256 and
temporary-image label equality. No Gateway Java/configuration was changed by Task 10. Local OrbStack
CNI/RWO evidence now passes. Target-cluster CNI, RWX/Ingress/TLS, external Secrets/registry/object-store,
PostgreSQL multi-replica recovery, Flink Operator, capacity, and HA evidence remain separately
`external_blocked`.

Final evidence hashes are recorded in the Task 10 report. A fresh Task 10 working-tree review package
is generated by the repository helper; its adjacent `.sha256` sidecar is authoritative.
No stage, commit, or push was performed.
