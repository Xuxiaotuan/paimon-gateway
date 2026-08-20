# 部署与运维设计

实现细节和命令见 [部署手册](../DEPLOYMENT.md)、[配置手册](../CONFIGURATION.md) 与 [运维手册](../OPERATIONS.md)。本页描述部署设计决策。

## 两个验证档位

| 档位 | 目的 | 能证明什么 | 不能证明什么 |
| --- | --- | --- | --- |
| 本地自动化 | `infra/e2e/full-stack-smoke.sh` | Java/Web 测试、H2 PostgreSQL mode Flyway V1–V11、模拟 Flink/Gravitino、JAR、前端构建、依赖审计、部署静态契约 | 真实数据库锁、Operator、CNI、RWX、Ingress/TLS |
| Live 非生产 | `LIVE_E2E=true infra/e2e/preview-export-cancel.sh` | 指定 Gateway Service 背后的真实 Preview、Export、取消、审计和 Flink CR 流程 | 未执行时不得推断；也不等价于生产容量/HA 验收 |

Live 脚本拒绝任意 `GATEWAY_BASE_URL`，只通过已确认 context/namespace 中的 Service port-forward 访问 Gateway；context 与 namespace 必须各含明确非生产标记，不能包含 `prod` 或使用 default/system namespace，并要求精确确认动作字符串。

## 容器和网络

Gateway 与 Web 使用非 root、只读根文件系统和受限 `/tmp`；Flink Pod 使用 `RuntimeDefault` seccomp、非 root、drop capabilities。Gravitino 包装镜像改为 UID/GID 10002。PostgreSQL 的 `/var/run/postgresql` 使用可写 `emptyDir`，避免只读根语义下 socket/lock 创建失败。

namespace 采用 default-deny。稳定 label `paimon.company.com/runtime: flink` 同时写入 Session podTemplate 和 Gateway 动态 Export podTemplate，NetworkPolicy 以该 label 精确选择 Flink Pod，并放行 DNS、Kubernetes API、Gateway callback、Gravitino 和 Flink 内部 8081 通信。环境必须按实际 Operator/Ingress namespace label 验证 rendered policy。

## 存储

控制面数据库和 Gravitino 数据是 RWO 持久卷；查询结果必须是 RWX。Gateway 和所有 Flink workload 使用同一 `paimon-query-results` PVC、`/results` 挂载和 `file:///results/` URI。Compose 命名卷不满足跨 Kubernetes Pod 共享，因此 Compose 明确只做控制面 smoke。

## 发布与恢复

Gateway 是 2 副本 RollingUpdate，`maxUnavailable: 0`、`maxSurge: 1`；Web 为 2 副本。查询提交使用数据库 claim/outbox，启动和定时恢复未完成 dispatch/cancel；Flink 状态恢复用 V11 持久 lease 和 `SKIP LOCKED`。恢复依赖数据库时钟语义、Kubernetes API 可用性和 CR label/attempt 匹配。

数据库迁移随 Gateway 启动自动前进到 V11。发布必须先备份，回滚必须检查旧镜像对新 schema 的兼容性；不提供自动 down migration。结果清理、取消和恢复的操作步骤见运维手册。

## 安全边界

Secrets 只由外部对象提供；仓库没有 Secret manifest。Web/Ingress 不暴露 `/internal`。Gateway ServiceAccount 无 Secret read；Flink Runtime 只具备 namespace 内 Pod/ConfigMap/Service 的运行权限。Job Token 仍可被 CR read 权限看到，因此该权限必须限制给 Gateway、Operator 和受控管理员。

## 当前状态

容器、Compose、Kustomize、RBAC/NetworkPolicy 和安全上下文已实现并通过静态检查；Task 9 自动化已交付。真实集群 apply、Operator 调和、RWX、CNI、TLS、Registry 和 PostgreSQL 多副本仍为 `external_blocked`，未声明已部署或生产可用。
