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
- Web：`/healthz`；
- Gravitino：`/api/version`；
- PostgreSQL：`pg_isready`；
- Flink：`FlinkDeployment/FlinkSessionJob.status`、JobManager/TaskManager Pod 和日志。

Actuator 当前只暴露 `health,info`，没有承诺 Prometheus metrics endpoint。需要指标时应先设计认证、网络和数据基数，再显式增加依赖/配置；不要直接暴露全部 Actuator endpoint。

## 查询状态与恢复

用户任务状态以 PostgreSQL 为准：`CREATED, ANALYZING, REJECTED, SUBMITTED, RUNNING, FINISHED, FAILED, CANCELLED, TIMEOUT, CLEANED`。终态不会回退。

Gateway 启动及每 30 秒默认执行两类恢复：

- dispatch/cancel outbox：重试未提交 Flink CR 和未完成取消清理；
- Flink status reconciliation：有界认领 `SUBMITTED|RUNNING`，读取匹配 CR 的终态并通过原状态机写回。

检查卡住任务时同时查看：

```bash
kubectl -n paimon-gateway logs deployment/gateway-api --since=30m | \
  rg 'dispatch|recovery|reconcile|cancel|query'
kubectl -n paimon-gateway get flinksessionjob,flinkdeployment -o wide
kubectl -n paimon-gateway describe flinksessionjob <name>
kubectl -n paimon-gateway describe flinkdeployment <name>
```

不要手工直接更新 `query_job.status` 或 outbox 状态，这会绕过状态机、幂等事件和审计。若要重启恢复器，滚动重启 Gateway 是可恢复操作，但应先记录受影响 queryId/attempt 和 CR 状态。

## 取消与结果清理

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

恢复后先用只读检查确认 Flyway V1–V11、表/索引/约束和审计数量，再允许 Gateway 连接。RWX 结果文件和数据库元数据必须采用一致恢复点；只恢复其中一侧会产生不可下载记录或孤儿文件。

## Secret 轮换

| Secret | 影响 | 推荐窗口 |
| --- | --- | --- |
| JWT Secret | 所有旧访问 Token 立即失效 | 通知用户重新登录，更新 Secret 后滚动 Gateway |
| Job Token Secret | 在途 Runner descriptor/callback 失败 | 等待/取消在途任务后轮换；检查恢复和失败任务 |
| 结果签名 Secret | 旧签名 URL 失效 | 更新后重新申请下载 URL |
| Bootstrap 密码 | 下次登录使用新密码 | 更新 Secret 并滚动 Gateway |
| PostgreSQL 密码 | 连接池失效 | 数据库和 Secret 协调更新，滚动 Gateway |

当前没有 JWT/Job Token 双密钥轮换窗口。不要在多个 Gateway 副本上临时使用不同 Secret。

## Live 非生产验收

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

本仓库验收未执行 Live E2E，真实结果仍为 `external_blocked`。

## 故障排查

### Gateway 启动失败：JWT 配置

症状包括 `gateway.auth.jwt-secret must contain at least 32 UTF-8 bytes` 或 bootstrap 字段缺失。

```bash
kubectl -n paimon-gateway describe pod -l app.kubernetes.io/name=gateway-api
kubectl -n paimon-gateway get secret paimon-gateway-secrets -o jsonpath='{.data}' | jq 'keys'
```

只检查 key 是否存在，不打印值。确认 `jwt-secret` 解码后至少 32 UTF-8 字节，五个必需 key 完整，然后滚动重启。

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
