# 部署与运维设计

实现细节和命令见 [部署手册](../DEPLOYMENT.md)、[配置手册](../CONFIGURATION.md) 与 [运维手册](../OPERATIONS.md)。本页描述部署设计决策。

## 两个验证档位

| 档位 | 目的 | 能证明什么 | 不能证明什么 |
| --- | --- | --- | --- |
| 本地自动化 | `infra/e2e/full-stack-smoke.sh` | Java/Web/Pekko 测试、H2 PostgreSQL mode Flyway V1–V13、模拟 Flink/Gravitino、JAR、前端构建、依赖审计、部署静态契约 | 真实数据库锁、Operator、CNI、RWX、Ingress/TLS |
| no-Flink Pekko E2E | `infra/e2e/pekko-preview.sh` | PostgreSQL、Gateway、真实 filesystem Paimon fixture、Pekko PREVIEW、下载、JOIN 拒绝、取消清理、查询服务停止因果失败 | Kubernetes、对象存储、生产容量/HA |
| OrbStack Pekko-only E2E | `infra/e2e/orbstack-pekko.sh` | 单节点 Kubernetes 调和、RWO PVC、CNI allow/deny、真实查询/取消、PQS/Gateway Pod 替换恢复 | Flink Operator、RWX 多节点、Ingress/TLS、生产容量/HA |
| Live 非生产 | `LIVE_E2E=true infra/e2e/preview-export-cancel.sh` | 指定 Gateway Service 背后的真实 Preview、Export、取消、审计和 Flink CR 流程 | 未执行时不得推断；也不等价于生产容量/HA 验收 |

Live 脚本拒绝任意 `GATEWAY_BASE_URL`，只通过已确认 context/namespace 中的 Service port-forward 访问 Gateway；context 与 namespace 必须各含明确非生产标记，不能包含 `prod` 或使用 default/system namespace，并要求精确确认动作字符串。

## 容器和网络

Gateway 与 Web 使用非 root、只读根文件系统和受限 `/tmp`；Pekko image 以 UID/GID 10003 运行，只暴露集群内 8091，并强制 `-Dconfig.file=/etc/paimon-query/application-prod.conf`。它只读挂载 warehouse 和配置，不挂 `/results`。Pekko JDK/JRE base 固定完整 RepoDigest，运行层不做 apt 安装，readiness 使用镜像 build stage 编译的纯 JDK `HttpClient` probe；架构匹配的 zstd JNI 随镜像放在只读 `/app/native`，不依赖 noexec `/tmp`。固定构建时间戳与规范化文件元数据使两轮 `--no-cache --provenance=false` 构建得到同一 image ID。Flink Pod 使用 `RuntimeDefault` seccomp、非 root、drop capabilities。Gravitino 包装镜像使用 UID/GID 10002。

正式 Gateway 镜像保留源码构建供应链，要求 Maven Central 或批准的 mirror/cache。受限网络下的 Task10 E2E 不复用旧镜像：宿主 JDK 17 从现有缓存离线构建当前 checkout JAR，再用固定 JRE digest、UID 10001、仅复制预构建 runtime root 的临时 Dockerfile 构建，并以 JAR SHA-256 label 验证来源。该路径只解决本地验收的构建网络门槛，不是正式镜像发布方式。

namespace 采用 default-deny。稳定 label `paimon.company.com/runtime: flink` 同时写入 Session podTemplate 和 Gateway 动态 Export podTemplate，NetworkPolicy 以该 label 精确选择 Flink Pod，并放行 DNS、Kubernetes API、Gateway callback、Gravitino 和 Flink 内部 8081 通信。环境必须按实际 Operator/Ingress namespace label 验证 rendered policy。

Pekko 的 ingress 只允许 Gateway 到 8091；egress 只允许 DNS 与 catalog（base 中为 Gravitino 8090），filesystem warehouse 通过只读 PVC 提供。对象存储 overlay 必须按真实 endpoint CIDR 另行放行，不能直接复制 Gateway 的通配 443 egress。

## 存储

控制面数据库和 Gravitino 数据是 RWO 持久卷；查询结果必须是 RWX。Gateway 和 Flink workload 使用 `paimon-query-results`，Pekko 只读 `paimon-warehouse`。Compose 的 no-Flink 路径让 fixture 与查询服务共享 warehouse 卷，但 `query-results` 只挂 Gateway，从而验证发布权隔离。fixture 只有在精确 schema/rows/splits 验证后才原子发布版本 marker；同一卷再次启动会先复验再跳过，绝不 append。无 marker 但非空的 warehouse 失败关闭并保留现场。

## 发布与恢复

Gateway 是 2 副本 RollingUpdate，`maxUnavailable: 0`、`maxSurge: 1`；Web 为 2 副本。查询提交使用数据库 claim/outbox，启动和定时恢复未完成 dispatch/cancel；Flink 状态恢复用 V11 持久 lease 和 `SKIP LOCKED`。PEKKO 使用 V13 的 DB-time `execution_owner + execution_lease_until` fencing，周期恢复只处理过期且 owner 非空的活动 work；scheduler 暂停或 DB 不可用可能安全失主，ownerless work 不会被自动采用。

数据库迁移随 Gateway 启动自动前进到 V13。发布必须先备份，回滚必须检查旧镜像对新 schema 的兼容性；不提供自动 down migration。升级前先用 Flyway history 与 `information_schema` 判定真实 schema：V12 没有 owner 列，必须停止新提交、把全部活动 PEKKO 视为 ownerless，并用仍兼容 V12 的控制面排空到 0 后才迁移；V13 才能查询 `execution_owner IS NULL`，最终 Gateway 对非空结果 fail-fast。迁移后遗留 ownerless 的处置只允许经审批回滚到已验证兼容控制面，或恢复备份/专门迁移工具，禁止手工更新状态/owner/lease。

Preview 回滚分两阶段：先设置 `preview-backend=flink, pekko.enabled=true`，保留 PQS/token/base URL/backend/recovery，让新 PREVIEW 走 Flink、已有 PEKKO 完成/失败/可取消；确认活动 PEKKO 为 0 后才设置 `pekko.enabled=false` 并下线 PQS/token。禁用但仍有活动 PEKKO 时启动必须 fail-fast。EXPORT 本来就保持 Flink，已持久化 attempt 不会被改写后端。

Kubernetes base 默认 `FLINK + PEKKO_ENABLED=false`。启用环境 overlay 必须同时提供 `paimon-gateway-secrets/pekko-service-token`、准备可读 warehouse、确认 NetworkPolicy endpoint，并显式设置 `preview-backend=pekko, pekko.enabled=true`。仓库的 `infra/k8s-overlays/pekko-rollback-stage-{1,2}` 只演示两阶段回滚，不包含 Secret 值。容量上调前分别压测活动查询数、split 并行度、结果字节上限和 Gateway 结果 executor 队列。

## 安全边界

Secrets 只由外部对象提供；仓库没有 Secret manifest。Web/Ingress 不暴露 `/internal`。Gateway ServiceAccount 无 Secret read；Flink Runtime 只具备 namespace 内 Pod/ConfigMap/Service 的运行权限。Job Token 仍可被 CR read 权限看到，因此该权限必须限制给 Gateway、Operator 和受控管理员。

## 当前状态

容器、Compose、Kustomize、RBAC/NetworkPolicy、两阶段回滚示例和安全上下文已实现并通过静态检查。Gateway↔Pekko 公共 no-Flink E2E 与本机 OrbStack Pekko-only overlay E2E 均使用当前 checkout 构建产物通过；后者进一步证明单节点 Kubernetes、RWO、CNI 正反向策略和 Pod 替换恢复。Flink Operator 调和、RWX 多节点、目标集群 CNI、TLS、Registry 和 PostgreSQL 多副本仍为 `external_blocked`，未声明生产可用。
