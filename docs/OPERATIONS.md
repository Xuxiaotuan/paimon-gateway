# 运维与排障

## 日常健康检查

```bash
kubectl -n paimon-gateway get pods -o wide
kubectl -n paimon-gateway get deploy,statefulset,svc,ingress,pvc
kubectl -n paimon-gateway get flinkdeployment,flinksessionjob
kubectl -n paimon-gateway get events --sort-by=.lastTimestamp
kubectl -n paimon-gateway logs deployment/gateway-api --since=15m
kubectl -n paimon-gateway logs deployment/gateway-web --since=15m
kubectl -n paimon-gateway logs statefulset/postgresql --since=15m
kubectl -n paimon-gateway logs deployment/gravitino --since=15m
```

端点：

- Gateway：`/actuator/health/liveness`、`/actuator/health/readiness`；
- Pekko Query Server：`/health/live`、`/health/ready`（仅集群内 8091）；
- Web：`/healthz`；
- Gravitino：`/api/version`；
- PostgreSQL：`pg_isready`；
- Flink：`FlinkDeployment/FlinkSessionJob.status`、JobManager/TaskManager Pod 和日志。

Actuator 暴露 `health,info,metrics`，但没有引入或承诺 Prometheus endpoint。`/actuator/metrics` 只供 Gateway 集群内 Service 或 `kubectl port-forward` 排障，Web/Nginx 不代理该路径；不要把它加入公网 Ingress。查询投递只使用固定 `outcome` 标签，不记录 SQL、queryId、租户或用户：

- `paimon.gateway.query.dispatch.enqueue`：`queued | rejected`；
- `paimon.gateway.query.dispatch.execution`：`dispatched | skipped | failed`；
- `paimon.gateway.query.dispatch.executor.active`；
- `paimon.gateway.query.dispatch.executor.queue.size`；
- `paimon.gateway.query.dispatch.executor.queue.remaining`。

例如：

```bash
kubectl -n paimon-gateway port-forward deployment/gateway-api 18081:8080
curl -fsS http://127.0.0.1:18081/actuator/metrics/paimon.gateway.query.dispatch.enqueue
curl -fsS http://127.0.0.1:18081/actuator/metrics/paimon.gateway.query.dispatch.executor.queue.size
```

## 查询状态与恢复

先查 `query_job.execution_backend`。FLINK attempt 由 CR reconciliation 恢复；PEKKO attempt 由 Gateway 的异步 HTTP handle 驱动，并由 V13 的 DB-time owner lease 约束。不要通过改 feature flag 改写已提交 attempt 的后端；`preview-backend` 只决定新 PREVIEW，`pekko.enabled` 决定历史 PEKKO 是否仍具备执行、取消和恢复能力。

用户任务状态以 PostgreSQL 为准：`CREATED, ANALYZING, REJECTED, SUBMITTED, RUNNING, FINISHED, FAILED, CANCELLED, TIMEOUT, CLEANED`。终态不会回退。

Gateway 启动及每 30 秒默认执行恢复：

- dispatch/cancel outbox：重试未提交 Flink CR 和未完成取消清理；
- Flink status reconciliation：有界认领 `SUBMITTED|RUNNING`，读取匹配 CR 的终态并通过原状态机写回；
- Pekko recovery：只扫描 lease 已按数据库时间过期且 `execution_owner IS NOT NULL` 的活动 PEKKO work，使用条件更新换取新 owner 后再失败关闭或恢复其生命周期。ownerless 活动 PEKKO 不在自动恢复集合中。

`execution_owner + execution_lease_until` 是 fencing token，不是普通心跳。续租和过期判断使用数据库时间；scheduler 长暂停、进程失速或数据库不可用可能使当前进程安全失去 ownership。续租条件更新失败后，旧进程不得继续发布结果或提交终态；恢复器只能处理已过期的 owned work，不能认领 `execution_owner IS NULL` 的活动 attempt。

检查卡住任务时同时查看：

```bash
kubectl -n paimon-gateway logs deployment/gateway-api --since=30m | \
  rg 'dispatch|recovery|reconcile|cancel|query'
kubectl -n paimon-gateway get flinksessionjob,flinkdeployment -o wide
kubectl -n paimon-gateway describe flinksessionjob <name>
kubectl -n paimon-gateway describe flinkdeployment <name>
```

不要手工直接更新 `query_job.status`、`execution_owner`、lease 或 outbox 状态，这会绕过状态机、fencing、幂等事件和审计。若要重启恢复器，滚动重启 Gateway 是可恢复操作，但应先记录受影响 queryId/attempt、owner/lease 和 CR 状态。

### 升级前 schema 门禁

先停止 rollout，不要让最终 Gateway 自动迁移。用受控 PostgreSQL URI 检查 Flyway 历史和列是否存在：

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

迁移失败、版本/列不一致或 search path 不正确都必须先调查。若没有 `execution_owner` 列，这是 V12/中间 preview schema：停止新提交，把全部活动 PEKKO 视为 ownerless，并运行不引用 V13 列的查询：

<!-- task10-v12-active-query:start -->
```sql
SELECT query_id, attempt, execution_backend, status
FROM query_job
WHERE execution_backend = 'PEKKO'
  AND status IN ('SUBMITTED', 'RUNNING')
ORDER BY query_id, attempt;
```
<!-- task10-v12-active-query:end -->

必须使用仍经验证兼容 V12 的旧控制面排空/取消到 0 行，之后才允许迁移 V13。不能先迁移再期待 recovery 认领。

若 `execution_owner` 列已存在，再查询 V13 ownerless active：

```sql
SELECT query_id, attempt, execution_backend, status,
       execution_owner, execution_lease_until
FROM query_job
WHERE execution_backend = 'PEKKO'
  AND status IN ('SUBMITTED', 'RUNNING')
  AND execution_owner IS NULL
ORDER BY query_id, attempt;
```

最终 Gateway 对非空结果 fail-fast。若已经迁移仍有 ownerless，只能在变更审批下回滚到已验证兼容当前 schema 的控制面排空，或恢复迁移前备份/使用专门且经过演练的迁移工具。禁止手工 `UPDATE` `status`、`execution_owner`、`execution_lease_until` 或相关 lease 字段。

## 取消与结果清理

Pekko 取消会先持久化 `CANCELLED`、撤销下载，再中断 Gateway 的 response/copy 并调用查询服务 DELETE；`.part` 和精确任务目录必须消失，晚到完成事件不能发布。查询服务不可用时持久化取消仍保留，外部清理按现有 outbox 重试。Flink 取消继续删除对应 CR。

`POST /api/queries/{queryId}/cancel` 先原子提交 `CANCELLED` 与 `CANCEL_PENDING`，再删除 Flink CR、撤销下载并删除查询结果目录。外部清理失败会由 outbox 重试，不能通过伪造 callback 覆盖取消终态。

结果授权默认 5 分钟，过期或撤销后下载返回 410。当前实现没有通用的“扫描所有过期结果文件并删除”的定时清理器或管理 API；非取消的过期文件容量治理必须在上线前补充受控保留策略，不能直接对 `/results` 做无边界递归删除。若磁盘告警，先按数据库中的 queryId/attempt、result URI、过期时间核对精确目标并备份，再走批准的删除流程。

## 日志与审计

Gateway 日志不应包含 SQL 原文、JWT、Job Token、签名 URL 或数据库密码。Job Token 会出现在 Flink CR args，限制 CR read 权限并避免把完整 CR 导出到普通工单。

审计 API：

```bash
curl --fail --silent \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  'https://<host>/api/audit?limit=100'
```

可按 `eventType` 和 `queryId` 过滤。审计 SQL 只有 SHA-256 与最长 256 字符摘要。下载成功/失败在资源流关闭时记录；客户端中断也应结合接入日志判断。

## PostgreSQL 备份与恢复

迁移前和发布前执行逻辑备份；命令中的 Secret 从受控环境提供，不写入命令行：

```bash
PGPASSWORD="$DB_PASSWORD" pg_dump \
  --host=<db-host> --username=paimon_gateway --dbname=paimon_gateway \
  --format=custom --no-owner --file=/secure-backup/paimon-gateway.dump
pg_restore --list /secure-backup/paimon-gateway.dump > /tmp/paimon-gateway.restore-list
```

同时记录：Git commit、Gateway/Runner/Web 镜像 digest、Flyway 当前版本、备份时间和数据库版本。备份文件应加密、限制权限并做离线恢复演练。

恢复会覆盖或合并数据库状态，可能丢失备份点后的任务、策略和审计，是破坏性操作。必须先停止写入、确认精确目标数据库、创建恢复前快照，并在隔离数据库演练：

```bash
createdb --host=<restore-host> --username=<admin> paimon_gateway_restore
PGPASSWORD="$RESTORE_PASSWORD" pg_restore \
  --host=<restore-host> --username=<admin> --dbname=paimon_gateway_restore \
  --clean --if-exists --no-owner /secure-backup/paimon-gateway.dump
```

恢复后先用只读检查确认 Flyway V1–V13、表/索引/约束和审计数量，再允许 Gateway 连接。RWX 结果文件和数据库元数据必须采用一致恢复点；只恢复其中一侧会产生不可下载记录或孤儿文件。

## Secret 轮换

| Secret | 影响 | 推荐窗口 |
| --- | --- | --- |
| JWT Secret | 所有旧访问 Token 立即失效 | 通知用户重新登录，更新 Secret 后滚动 Gateway |
| Job Token Secret | 在途 Runner descriptor/callback 失败 | 等待/取消在途任务后轮换；检查恢复和失败任务 |
| 结果签名 Secret | 旧签名 URL 失效 | 更新后重新申请下载 URL |
| Bootstrap 密码 | 下次登录使用新密码 | 更新 Secret 并滚动 Gateway |
| PostgreSQL 密码 | 连接池失效 | 数据库和 Secret 协调更新，滚动 Gateway |
| Pekko service token | 在途/新 PEKKO 内部请求可能 401 | 活动 PEKKO 存在时保持 `pekko.enabled=true`，同步更新两端后滚动；仅在活动数为 0 的第二阶段回滚后移除 |

当前没有 JWT/Job Token 双密钥轮换窗口。不要在多个 Gateway 副本上临时使用不同 Secret。

## Live 非生产验收

不依赖 Flink/Kubernetes 的真实 Pekko 验收：

```bash
infra/e2e/pekko-preview.sh
```

脚本创建唯一 Compose project，只在内部 Docker 网络运行 PostgreSQL、Gateway、Pekko Query Server 与 Paimon fixture，不占用宿主 8080/8091；结束或失败都会 `down --volumes` 清理自己的容器与卷。它不是单测：会经公共 API 提交、轮询、下载并验证 `columns/types/rows/truncated`，再验证 JOIN 失败、取消无结果和查询服务停止导致的失败。取消与停止服务前，脚本必须同时观察 Gateway `RUNNING` 和 Query Server 在真实 Paimon row stream 上发布的 query/attempt active marker；取消后 marker 与 `data.json/.part` 均须消失，停止服务导致的 `FAILED` 还须在容器被 SIGKILL 后发生并匹配持久化转换。该 marker 来自默认禁用且严格限定 fixture/token/tenant/table 的 test-only hook，不能在共享或生产环境开启。

该脚本不允许复用旧 Gateway image。在 Docker build 网络无法访问 Maven Central（例如 HTTP 403）时，它要求宿主 JDK 17 和现有 Maven 缓存，离线构建当前 checkout 的 Gateway JAR，然后用固定 JRE digest、非 root、仅 `COPY` 预构建 runtime root 的 Task10-only Dockerfile 建立临时镜像；JAR SHA-256 同时写入并核验 image label。生产 `gateway-api/Dockerfile` 仍需要 Maven Central 或批准的企业 mirror/cache，这一网络门槛与本地 E2E artifact 路径必须分别记录。Pekko assembly 也来自当前宿主构建；runtime image 将架构匹配的 zstd JNI 固定在只读 `/app/native`，不依赖 noexec `/tmp`。

本机 OrbStack Kubernetes 的 Pekko-only 验收：

```bash
infra/e2e/orbstack-pekko-overlay-test.sh
infra/e2e/orbstack-pekko.sh
kubectl -n paimon-gateway get pods,pvc,networkpolicy
```

脚本只接受 `orbstack` context 和带 `paimon-gateway.io/orbstack-managed=true` 所有权标签的 namespace，动态创建 Secret，不修改其他 namespace。数据库/JWT/Job Token/结果签名/bootstrap 值随机生成；Pekko service token 是 active-read 测试 hook 强制要求的固定 Task 10 本地值，不是生产凭据，禁止把该 hook/token/overlay 用于共享或生产环境。脚本会执行真实 PREVIEW、JOIN 拒绝、active cancel、精确 PQS/Gateway Pod 强制删除、数据库/结果持久化与 NetworkPolicy 正反探针。允许探针只针对本地 JVM 重启期间的短暂节点抖动做最多三次有限重试；未标记探针必须单次证明被阻断。成功后保留 namespace 和 PVC 供复查，端口转发不会保留。

访问时另开终端：

```bash
kubectl -n paimon-gateway port-forward svc/gateway-web 18080:8080
```

删除 namespace 会删除本地数据库、warehouse、Gravitino 与结果 PVC，需单独确认后才执行。

先在无外部动作的模式验证门禁：

```bash
infra/e2e/live-gates-test.sh
```

真实脚本会提交 Preview、Export，取消 Export 并读取审计，且会产生/删除查询级 Flink CR。只能使用明确的非生产目标：

```bash
export LIVE_E2E=true
export E2E_KUBE_CONTEXT=staging-cluster
export E2E_NAMESPACE=gateway-test
export E2E_GATEWAY_SERVICE=gateway-api
export E2E_GATEWAY_SERVICE_PORT=8080
export E2E_USERNAME=<from-secret-manager>
export E2E_PASSWORD=<from-secret-manager>
export E2E_CATALOG=sales
export E2E_SCHEMA=reporting
export E2E_TABLE=orders
export LIVE_E2E_CONFIRM='RUN LIVE E2E context=staging-cluster namespace=gateway-test service=gateway-api:8080 actions=preview,export,cancel,audit'
infra/e2e/preview-export-cancel.sh
```

脚本拒绝 `GATEWAY_BASE_URL` 和调用者指定的 `E2E_LOCAL_PORT`，要求 `kubectl` 自动分配一个 `127.0.0.1` 端口并从唯一的 loopback binding 日志解析它，从而避免端口抢占/复用；拒绝包含 `prod`、default/system namespace 或缺少 `dev/development/stage/staging/test/qa/sandbox/local` 标记的 context/namespace。默认查询超时 180 秒（允许 10–900），port-forward 就绪超时 30 秒（允许 1–60）。

Flink `preview-export-cancel.sh` 的目标集群 Live E2E 尚未执行，仍为 `external_blocked`。Pekko-only OrbStack Live E2E 已执行通过，但只支持单节点本地开发结论，不能升级为生产集群证据。

## 故障排查

### Gateway 启动失败：JWT 配置

症状包括 `gateway.auth.jwt-secret must contain at least 32 UTF-8 bytes` 或 bootstrap 字段缺失。

```bash
kubectl -n paimon-gateway describe pod -l app.kubernetes.io/name=gateway-api
kubectl -n paimon-gateway get secret paimon-gateway-secrets -o jsonpath='{.data}' | jq 'keys'
```

只检查 key 是否存在，不打印值。确认 `jwt-secret` 解码后至少 32 UTF-8 字节，六个必需 key 完整，然后滚动重启。

### Flyway 或数据库连接失败

```bash
kubectl -n paimon-gateway logs deployment/gateway-api | rg 'Flyway|JDBC|postgres'
kubectl -n paimon-gateway exec statefulset/postgresql -- \
  pg_isready -U paimon_gateway -d paimon_gateway
```

检查 Service DNS、Secret、NetworkPolicy、数据库容量和 schema history。不要删除 `flyway_schema_history` 或手工跳版本。

### Web 正常但 API 401/502

```bash
curl -i https://<host>/healthz
curl -i https://<host>/api/auth/me
kubectl -n paimon-gateway logs deployment/gateway-web --since=10m
kubectl -n paimon-gateway get endpoints gateway-api gateway-web
```

401 通常是 JWT 缺失/过期；502 检查 Nginx 到 `gateway-api:8080` 的 Service/NetworkPolicy。`/internal/...` 经 Web 返回 404 是预期安全行为。

### 元数据为空

静态元数据先按数据库策略过滤；没有允许 Preview/Export 的策略时返回空列表。检查 `/api/policies`、Gravitino `/api/version`、metalake 和 catalog 名。不要通过放开全租户策略绕过问题。

### 运行态元数据一直 PENDING

检查 Session `FlinkDeployment paimon-query-session`、生成的 `FlinkSessionJob`、Runner image、Paimon connector、Gravitino 和 RWX。固定 kind 区分大小写，只接受小写。结果 publication 有短暂窗口；持续失败应查看 callback 和结果文件，而不是扩大轮询为无限等待。

### Flink Pod 无法通信

```bash
kubectl -n paimon-gateway get pods -l paimon.company.com/runtime=flink --show-labels
kubectl -n paimon-gateway describe networkpolicy flink-runtime
kubectl -n paimon-gateway get networkpolicy -o yaml
```

确认 Session 和动态 Export Pod 都有稳定 runtime label，DNS 53、Kubernetes API 443、Gateway 8080、Gravitino 8090、Flink 8081 规则与集群实际 namespace label 一致。静态 base 的 label 假设必须在目标 CNI 验证。

### Pekko PREVIEW 失败或一直 RUNNING

```bash
kubectl -n paimon-gateway get pod,svc,endpoints -l app.kubernetes.io/name=pekko-query-server
kubectl -n paimon-gateway logs deployment/pekko-query-server --since=10m
kubectl -n paimon-gateway describe networkpolicy pekko-query-server
kubectl -n paimon-gateway exec deployment/gateway-api -- \
  curl --fail --silent http://pekko-query-server:8091/health/ready
```

先确认 Gateway 新任务的 `execution_backend=PEKKO`、`PEKKO_ENABLED=true`、两端 `pekko-service-token` 同步、外部 HOCON 可读、catalog alias/warehouse 正确。`UNSUPPORTED_SQL`、`TABLE_NOT_FOUND`、`SNAPSHOT_NOT_FOUND`、`SCAN_LIMIT_EXCEEDED`、`OVERLOADED`、`TIMEOUT`、`CATALOG_UNAVAILABLE` 与 `INTERNAL_EXECUTION_ERROR` 是查询服务稳定类型；公共 API 仍只暴露受控终态摘要，不应从日志复制路径、token 或第三方异常给用户。

回滚必须分两阶段。第一阶段设置 `GATEWAY_EXECUTION_PREVIEW_BACKEND=flink`，但保持 `PEKKO_ENABLED=true`、PQS/token/base URL/backend/recovery；滚动 Gateway 后提交新 PREVIEW 并确认其数据库后端为 FLINK，已有 PEKKO 仍可完成、失败或取消。持续检查：

```sql
SELECT count(*) AS active_pekko
FROM query_job
WHERE execution_backend = 'PEKKO'
  AND status IN ('SUBMITTED', 'RUNNING');
```

只有精确为 0 才进入第二阶段：设置 `PEKKO_ENABLED=false`，再下线 PQS 和 token。禁用状态若仍检测到活动 PEKKO，Gateway 应 fail-fast；不要把启动失败当成可忽略告警。Kubernetes 示例分别位于 `infra/k8s-overlays/pekko-rollback-stage-1` 和 `pekko-rollback-stage-2`。EXPORT 无需切换且始终要求 Flink。不要为回滚删除 V13 数据库列、结果卷或 warehouse。

默认容量是 4 个活动查询、每查询并行 4、256 splits、1,000 行、30 秒、64 KiB request envelope、Gateway 2 MiB 结果和 8 worker/32 queue。出现 429/`OVERLOADED` 时先降入口并发或扩容实例；任何上调都必须同时评估 reader 数、文件句柄、heap/direct memory、warehouse 吞吐和 Gateway 结果 executor 饱和度。

### Runner callback 401

常见原因是 Job Token 过期（默认 24h）、Secret 轮换、queryId/attempt 不匹配或 CR args 被改变。不要把 Token 打到日志。确认 Gateway 副本使用同一 Secret；对已失败任务按运营策略重提新任务，不手工伪造 callback。

### 结果 410 或文件不存在

检查任务是否 `FINISHED`、`downloadable` 是否为 true、授权是否超过 5 分钟、结果是否撤销/清理，以及 Gateway 和 Runner 是否看到同一 `/results/<tenant>/<query>/<attempt>/`。确认 PVC 是 RWX 并在多节点实际验证。不要延长 URL 来掩盖 RWX 问题。

### PostgreSQL 容器无法创建 socket lock

K8s 清单为 `/var/run/postgresql` 挂载 UID/GID 70 可写 `emptyDir`。运行：

```bash
infra/scripts/verify-postgresql-readonly.sh
kubectl -n paimon-gateway describe pod -l app.kubernetes.io/name=postgresql
```

若环境安全策略改变 UID/GID，必须重新验证只读根、数据目录、`/tmp` 与 socket 目录权限。

## 已知剩余风险

- H2 PostgreSQL mode 不替代真实 PostgreSQL 多副本和 `SKIP LOCKED` 竞争验证；
- Fake/WireMock Flink/Gravitino 不替代 Operator、真实 Catalog 和 Paimon 数据；
- 未验证 RWX 多节点一致性、Ingress/TLS、CNI/RBAC、Registry 拉取和容器漏洞；
- Runner shaded JAR 构建仍可能输出依赖资源重叠警告；
- 环境未安装 ShellCheck，本轮脚本证据是 Bash 语法、门禁行为和完整 smoke。
- macOS/JDK 17 纯 JDK provider 缺少 `SecureDirectoryStream`；目录 `fileKey`/`NOFOLLOW_LINKS` 重验不能消除同 UID 恶意 rename 的残余竞态。必须让 Gateway 独占并以 UID 10001 权限隔离结果根，Pekko Pod 不挂载 `/results`，且禁止不受信 workload 使用相同 UID。
