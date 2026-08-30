# 部署手册

本手册描述仓库提供的部署包及其边界。Pekko-only overlay 已在本机 OrbStack Kubernetes 完成真实调和和查询/恢复验收，但只覆盖单节点、RWO、ClusterIP 的非生产形态。Flink Operator、RWX 多节点、Ingress/TLS、外部 Secret/Registry 和生产 HA 仍是 `external_blocked`，不能据此宣称生产就绪。

## 产物和固定版本

| 产物 | 基础镜像/版本 | 端口与关键路径 |
| --- | --- | --- |
| `paimon-gateway-api:1.0.0` | build `maven:3.9.11-eclipse-temurin-17`；runtime `eclipse-temurin:17.0.16_8-jre-jammy` | 8080；JAR `/app/gateway-api.jar`；结果 `/results` |
| `paimon-query-runner:1.0.0` | `flink:1.19.1-scala_2.12-java17` + Paimon `1.2.0` | Runner `/opt/flink/usrlib/paimon-query-runner.jar`；connector `/opt/flink/lib/paimon-flink-1.19-1.2.0.jar` |
| `paimon-pekko-query-server:1.0.0` | Java 17、Scala 2.13.12、Pekko 1.1.3、Paimon 1.2.0 assembly | 仅内部 8091；JAR `/app/pekko-query-server.jar`；外部 HOCON `/etc/paimon-query/application-prod.conf` |
| `paimon-gateway-web:1.0.0` | build `node:22.19.0-bookworm-slim`；runtime `nginxinc/nginx-unprivileged:1.29.1-alpine3.22` | 8080；`/healthz` |
| `paimon-gravitino:1.2.0` | `apache/gravitino:1.2.0` 的非 root 包装 | 8090；`/api/version` |
| PostgreSQL | `postgres:16.10-alpine3.22` | 5432 |

构建：

```bash
(cd pekko-query-server && sbt -batch clean test assembly verifyAssemblyContents)
docker build -t paimon-gateway-api:1.0.0 gateway-api
docker build -t paimon-query-runner:1.0.0 query-runner
docker build -t paimon-gateway-web:1.0.0 web
docker build -t paimon-gravitino:1.2.0 infra/gravitino
docker build -f pekko-query-server/Dockerfile --target runtime -t paimon-pekko-query-server:1.0.0 .
```

Pekko Dockerfile 按 Task 10 边界消费已验证 assembly，不在镜像构建中重复访问 SBT 仓库；缺少上述 JAR 时镜像构建必须失败。它还从 assembly 提取与目标架构匹配的 zstd JNI 到只读 `/app/native`，通过 `ZstdNativePath` 加载，避免依赖容器 `/tmp` 可执行。JDK/JRE 均固定完整 RepoDigest。

生产 Gateway Dockerfile 仍是源码构建路径，构建环境必须能够访问 Maven Central，或使用组织批准的镜像/依赖缓存。本地 Docker build 遇到 Maven Central HTTP 403 是构建网络门槛，不能用旧 Gateway image 绕过，也不能把较低层级测试当成 E2E。`infra/e2e/pekko-preview.sh` 的受限网络路径会在宿主 JDK 17 上用现有 Maven 缓存离线构建当前 checkout 的 Gateway JAR，再通过 `infra/e2e/gateway-runtime.Dockerfile` 和 Compose override 构建仅复制该 JAR 的临时 runtime image。该测试镜像固定 JRE RepoDigest、以 UID 10001 运行，并用 JAR SHA-256 label 校验来源；它只用于本地验收，不替代生产 source-build image 或正式供应链。

Gateway、Web、Pekko 和 Flink workload 使用非 root 用户、禁止权限提升并丢弃 Linux capabilities；Pekko 使用 UID/GID 10003、只读根和受限 `/tmp`。Pekko 不挂结果目录；Runner 健康状态来自 Flink CR/JobManager。

## Docker Compose：no-Flink PREVIEW

```bash
cp infra/.env.example infra/.env
# 编辑 infra/.env；不要提交
docker compose --env-file infra/.env -f infra/docker-compose.yml config
docker compose --env-file infra/.env -f infra/docker-compose.yml up --build -d
docker compose --env-file infra/.env -f infra/docker-compose.yml ps
curl --fail http://127.0.0.1:8080/healthz
```

停止但保留数据卷：

```bash
docker compose --env-file infra/.env -f infra/docker-compose.yml down
```

Compose 还构建真实 filesystem Paimon fixture 与 Pekko Query Server，并默认把新 PREVIEW 路由到 Pekko；查询服务只读 `paimon-warehouse`，结果卷只挂 Gateway。fixture 在精确验证 schema、3/256 行、2/1 snapshots 和 256 splits 后原子写版本 marker；保留卷重启时复验并跳过，无 marker 的非空卷失败关闭。可先运行 `infra/e2e/fixture-idempotency.sh`，再运行 `infra/e2e/pekko-preview.sh` 验证提交、FINISHED、下载 JSON、JOIN 拒绝、active-query 取消清理和服务停止导致的失败。后者会自行构建当前 checkout 的宿主 Gateway JAR 和临时 runtime image，不读取旧 Gateway image；需要宿主 JDK 17、可用 Maven 离线缓存及 Docker。EXPORT 与运行态元数据仍要求 Flink/Kubernetes。手工环境不要使用 `down -v`，除非已明确批准删除本地 PostgreSQL、Gravitino、warehouse 和结果卷；E2E 脚本使用唯一 project 并只删除自己创建的卷。

## OrbStack Kubernetes：Pekko-only 开发环境

`infra/k8s-overlays/orbstack-pekko` 从 base 删除 Flink CR、Ingress/TLS 和 Flink RBAC，使用单副本 Gateway、RWO 结果/warehouse PVC、ClusterIP 与端口转发。先做静态检查：

```bash
infra/e2e/orbstack-pekko-overlay-test.sh
kubectl apply --dry-run=client -k infra/k8s-overlays/orbstack-pekko
```

真实执行要求当前 context 精确为 `orbstack`。脚本拒绝接管没有 `paimon-gateway.io/orbstack-managed=true` 标签的同名 namespace；数据库、JWT、Job Token、结果签名和 bootstrap 密码随机生成并直接写入集群，不进入 Kustomize 或日志。为启用默认关闭且多重限定的 active-read 测试 hook，Pekko service token 必须使用代码要求的固定 Task 10 本地测试值；它不是生产凭据，该 hook/token/overlay 禁止用于共享或生产环境。脚本会构建当前 checkout 的 Gateway/Pekko 镜像，创建真实 Paimon fixture，并验证支持查询、JOIN 拒绝、active cancel、PQS 强制删除导致唯一 `RUNNING→FAILED`、PQS 恢复后再查询、Gateway 强制删除后的 PostgreSQL/结果 PVC 持久化，以及 NetworkPolicy 允许/拒绝路径。

```bash
infra/e2e/orbstack-pekko.sh
kubectl -n paimon-gateway get pods,pvc,networkpolicy
kubectl -n paimon-gateway port-forward svc/gateway-web 18080:8080
```

成功后 namespace 会保留，访问 `http://127.0.0.1:18080`。该 profile 不安装也不测试 Flink Operator、Ingress/TLS、RWX 或多副本。删除 namespace 会删除其 PostgreSQL、Gravitino、warehouse 和结果 PVC 数据，必须作为独立破坏性操作确认：`kubectl delete namespace paimon-gateway`。

## Kubernetes 前置条件

- Kubernetes 集群及 `kubectl`/Kustomize；
- Flink Kubernetes Operator，已安装 `flink.apache.org/v1beta1` 的 `FlinkDeployment` 和 `FlinkSessionJob` CRD；
- 可拉取五个环境镜像的 Registry/ImagePullSecret；
- 支持 `ReadWriteMany` 的 StorageClass，Gateway、Session Job 和 Application Job 可同时挂载；
- ingress-nginx，namespace 名称和 label 与清单 NetworkPolicy 相符；
- TLS Secret/证书控制器；
- 外部 Secret 管理器或受控 Secret 注入；
- 支持清单 NetworkPolicy 的 CNI；
- 可访问真实 Paimon 仓库、Gravitino 和 PostgreSQL 的网络与凭据。

## 环境 overlay

`infra/k8s` 是 base，不应直接用于正式环境。overlay 至少要：

1. 将 `paimon-gateway-api:1.0.0`、`paimon-gateway-web:1.0.0`、`paimon-query-runner:1.0.0`、`paimon-pekko-query-server:1.0.0`、`paimon-gravitino:1.2.0` 替换为不可变 digest 或环境 Registry tag；
2. 同时修改 `configmap.yaml` 的 `RESULT_DOWNLOAD_BASE_URI` 和 `ingress.yaml` 的 host；
3. 指定确认支持 RWX 的 StorageClass、容量和备份策略；
4. 调整资源 requests/limits、Gateway 副本和 Flink slot/副本；
5. 按集群实际 Operator namespace、DNS、API Server 和 ingress controller label 修订 NetworkPolicy；
6. 通过 Secret controller 创建 `paimon-gateway-secrets` 与 `paimon-gateway-tls`，不要在 Git 中添加 Secret manifest；
7. 对 PostgreSQL 和 Gravitino 使用外部托管/高可用后端。base 中 PostgreSQL 是单实例，Gravitino 使用持久化到 RWO PVC 的嵌入式 H2 元数据，仅适合非生产验证。
8. base 保持 `GATEWAY_EXECUTION_PREVIEW_BACKEND=flink` 和 `PEKKO_ENABLED=false`。启用 Pekko 的环境 overlay 必须同时提供 `pekko-service-token`、准备 `paimon-warehouse` 或对象存储配置、收窄相应 egress，并显式 patch 为 `preview-backend=pekko, pekko.enabled=true`。

Gateway 和所有 Flink Pod 的结果挂载必须保持：

```text
PVC: paimon-query-results
mountPath: /results
RESULT_STORAGE_BASE_URI: file:///results/
RESULT_STORAGE_CLAIM_NAME: paimon-query-results
```

三者任一不一致都会导致 Runner 写入后 Gateway 无法验证/下载结果。

Pekko Pod 不得挂载上述结果 PVC。Gateway 的 Pekko 发布路径使用专用 UID 10001 独占、权限隔离的结果根；Flink Runner 是保留的受信任独立写者。provider 支持时发布器使用 `SecureDirectoryStream`，否则使用 real path、`NOFOLLOW_LINKS` 与父链/文件 `fileKey` 的操作前后重验。macOS/JDK 17 的纯 JDK fallback 无法消除同 UID 恶意 rename 的剩余竞态，因此不得让不受信 Pod/进程以 Gateway UID 访问结果根，也不得宣称已完全消除 TOCTOU。

## Secret 与 TLS

base 只引用 `paimon-gateway-secrets` 的以下 key：

`postgres-password`、`jwt-secret`、`job-token-secret`、`result-signing-secret`、`bootstrap-password`、`pekko-service-token`。

`jwt-secret` 至少 32 UTF-8 字节。Secret 不应出现在 ConfigMap、Kustomize patch、容器参数或日志。Ingress 只把 `/` 路由给 Web，Web 只代理 `/api/` 并拒绝 `/internal/`；不要新增直接指向 Gateway `/internal/**` 的 Ingress。

Job Token 会作为 Flink CR argument 出现。Gateway Role 仅允许在当前 namespace 对 `flinksessionjobs/flinkdeployments` 执行 `create,update,patch,delete,get`，无 Secret read 和通配权限；仍应把 CR read 视为敏感权限。

## 静态校验和发布

不修改集群的校验：

```bash
infra/scripts/verify-deployment.sh
kubectl kustomize infra/k8s > /tmp/paimon-gateway-rendered.yaml
kubectl kustomize infra/k8s-overlays/pekko-rollback-stage-1 > /tmp/paimon-gateway-rollback-stage-1.yaml
kubectl kustomize infra/k8s-overlays/pekko-rollback-stage-2 > /tmp/paimon-gateway-rollback-stage-2.yaml
kubectl kustomize infra/k8s-overlays/orbstack-pekko > /tmp/paimon-gateway-orbstack-pekko.yaml
kubectl apply --dry-run=client -k infra/k8s
```

完整 client dry-run 需要本机能发现 Flink CRD schema。`verify-deployment.sh` 还要求 Docker Compose、kubectl，并验证 RWX 路径、只读根文件系统、Flink 稳定 label、NetworkPolicy、PostgreSQL socket 挂载以及 `/internal` 不代理。

发布到明确的非生产 overlay 前：

```bash
kubectl --context <nonprod-context> kustomize <overlay-dir> > /tmp/paimon-gateway-rendered.yaml
kubectl --context <nonprod-context> apply --server-side --dry-run=server -f /tmp/paimon-gateway-rendered.yaml
kubectl --context <nonprod-context> apply -f /tmp/paimon-gateway-rendered.yaml
```

对 base 的真实 apply 会创建 namespace、PVC、workload、RBAC、NetworkPolicy、Ingress 和 Flink Session CR，属于外部变更，必须单独审批。OrbStack Pekko-only overlay 的真实 apply 与故障恢复验收已在本机 `orbstack` context 执行；它不等价于 base/生产形态验收。

## Flyway V1–V13

Gateway 启动时由 Flyway 按版本迁移；生产数据库必须先备份并保证只有受控实例执行迁移。

| 版本 | 作用 |
| --- | --- |
| V1 | `query_job`、幂等 `query_job_transition_event` |
| V2 | Export 格式、`query_result`、结果撤销和过期索引 |
| V3 | 版本化表策略、不可变查询审计与索引 |
| V4 | 审计 attempt/callback 身份及幂等约束 |
| V5 | Catalog/Schema/批准 SQL、提交 claim、durable dispatch outbox |
| V6 | 取消前 dispatch 状态、重试计数和 `next_attempt_at` |
| V7 | durable cancellation/cleanup 状态 |
| V8 | 运行态元数据请求、固定 kind、缓存/生成约束 |
| V9 | requester 查询列表索引 |
| V10 | 可协调任务索引 |
| V11 | `reconcile_after`、lease 和轮转索引 |
| V12 | 持久化 `execution_backend` 与按后端恢复索引 |
| V13 | PEKKO attempt 的 `execution_owner`、`execution_lease_until`、一致性约束和过期 owned-work 恢复索引 |

迁移只前进，没有仓库内 down migration。回滚应用镜像不等于回滚数据库 schema；先验证旧版本能读取当前 V13 schema。若不能，恢复整库备份并回滚应用属于单独的破坏性变更窗口。

### 升级前版本检测与分流

先停止 rollout，但不要先启动会自动执行 V13 的最终 Gateway。使用受控 PostgreSQL URI 运行只读探针；输出同时给出最近 Flyway 记录和 `execution_owner` 列是否实际存在，避免根据镜像版本猜 schema：

<!-- task10-schema-version-probe:start -->
```bash
psql "$PAIMON_GATEWAY_PGURI" -v ON_ERROR_STOP=1 -P pager=off <<'SQL'
SELECT installed_rank, version, description, success, installed_on
FROM flyway_schema_history
ORDER BY installed_rank DESC
LIMIT 5;

SELECT EXISTS (
  SELECT 1
  FROM information_schema.columns
  WHERE table_schema = ANY (current_schemas(false))
    AND table_name = 'query_job'
    AND column_name = 'execution_owner'
) AS has_execution_owner;
SQL
```
<!-- task10-schema-version-probe:end -->

若最近迁移失败、Flyway 版本与列存在性矛盾、`query_job` 不在当前 search path，立即停止升级并调查；不要继续执行下面任一分支。

#### V12 或中间 preview schema：没有 `execution_owner` 列

先停止所有新查询提交。此 schema 上所有活动 PEKKO 都按 ownerless 处理；下列查询故意不引用 V13 才存在的列：

<!-- task10-v12-active-query:start -->
```sql
SELECT query_id, attempt, execution_backend, status
FROM query_job
WHERE execution_backend = 'PEKKO'
  AND status IN ('SUBMITTED', 'RUNNING')
ORDER BY query_id, attempt;
```
<!-- task10-v12-active-query:end -->

只允许使用仍经验证兼容 V12 schema 的旧控制面排空或取消这些 attempt。反复执行该查询，直到精确返回 0 行；只有这时才允许启动迁移 V13 的最终版本。禁止先迁移再期待 V13 自动认领这些记录。

#### V13 schema：已有 `execution_owner` 列

迁移已存在时再执行 ownerless 检测：

```sql
SELECT query_id, attempt, execution_backend, status,
       execution_owner, execution_lease_until
FROM query_job
WHERE execution_backend = 'PEKKO'
  AND status IN ('SUBMITTED', 'RUNNING')
  AND execution_owner IS NULL
ORDER BY query_id, attempt;
```

正常从最后正式版升级时应为 0 行；最终 Gateway 检测到任一 ownerless 活动 PEKKO 会 fail-fast。若数据库已经迁移到 V13 且查询非空，只能在变更审批下回滚到已验证兼容当前 schema、且能安全管理这些 attempt 的控制面并排空，或恢复迁移前备份/使用专门且经过演练的迁移工具。禁止手工 `UPDATE query_job` 修改 `status`、`execution_owner` 或 `execution_lease_until`，也不得靠 V13 migration 或最终 Gateway 静默处置。

## 发布检查

```bash
kubectl -n paimon-gateway get deploy,statefulset,pod,svc,ingress,pvc
kubectl -n paimon-gateway get flinkdeployment,flinksessionjob
kubectl -n paimon-gateway rollout status deployment/gateway-api --timeout=5m
kubectl -n paimon-gateway rollout status deployment/gateway-web --timeout=5m
kubectl -n paimon-gateway rollout status deployment/pekko-query-server --timeout=5m
kubectl -n paimon-gateway get flinkdeployment paimon-query-session -o yaml
kubectl -n paimon-gateway logs deployment/gateway-api --since=10m
```

健康端点：Gateway `/actuator/health/liveness`、`/actuator/health/readiness`；Pekko `/health/live`、`/health/ready`；Web `/healthz`；Gravitino `/api/version`；PostgreSQL 使用 `pg_isready`；Flink 以 CR status、JobManager/TaskManager Pod 与日志为准。

仅在真实非生产目标、门禁变量和精确确认满足时运行 Live E2E；见 [运维手册](OPERATIONS.md)。

## 回滚

新 PREVIEW 的选择与历史 PEKKO attempt 的处理能力必须分开回滚：

1. 第一阶段应用 `infra/k8s-overlays/pekko-rollback-stage-1`：`GATEWAY_EXECUTION_PREVIEW_BACKEND=flink`、`PEKKO_ENABLED=true`。保留 PQS Deployment、base URL、service token、PEKKO backend、DB-time lease 和 recovery。滚动 Gateway 后提交一个新 PREVIEW，确认其 `execution_backend=FLINK`；已有 PEKKO 继续完成、失败或可取消。
2. 等待活动 PEKKO 归零：

   ```sql
   SELECT count(*) AS active_pekko
   FROM query_job
   WHERE execution_backend = 'PEKKO'
     AND status IN ('SUBMITTED', 'RUNNING');
   ```

3. 只有结果精确为 `0` 时，应用 `infra/k8s-overlays/pekko-rollback-stage-2`：保持新 PREVIEW 走 Flink，设置 `PEKKO_ENABLED=false`，移除 Gateway 和 PQS Deployment 的 token 引用并把示例 PQS Deployment 缩为 0；此后才可从外部 Secret 删除 `pekko-service-token`。

overlay 不包含任何 Secret 值；第一阶段继承 base 的外部 Secret 引用。若 `PEKKO_ENABLED=false` 而数据库仍有活动 PEKKO，Gateway 必须 fail-fast，不能静默启动。EXPORT 始终依赖 Flink。

先停止新查询或限制入口，再记录当前 revision、镜像 digest 和 Flyway 版本：

```bash
kubectl -n paimon-gateway rollout history deployment/gateway-api
kubectl -n paimon-gateway rollout undo deployment/gateway-api
kubectl -n paimon-gateway rollout undo deployment/gateway-web
kubectl -n paimon-gateway rollout status deployment/gateway-api --timeout=5m
```

Runner 镜像由 Gateway 配置和 Session `FlinkDeployment` 同时引用，回滚时必须保持二者一致。不要删除 PVC、namespace 或数据库来“回滚”。若 V13 后数据库发生写入，恢复旧备份会丢失备份点后的任务、策略和审计，必须先评估并批准。

## 外部未验证项

本机 OrbStack 已验证单节点 CNI NetworkPolicy 的允许/拒绝路径、RWO PVC 持久化、PQS/Gateway Pod 替换与真实 Paimon PREVIEW。仍为 `external_blocked`：真实 PostgreSQL 多副本 `SKIP LOCKED`；Flink Operator CR 状态时序；RWX 多节点可见性/原子 rename；目标生产 CNI；Ingress/TLS；Secret controller；Registry/ImagePullSecret；托管 PostgreSQL/Gravitino；容器漏洞扫描；生产负载、容量、备份恢复演练。
