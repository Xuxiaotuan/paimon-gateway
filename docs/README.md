# Paimon Gateway 文档

本文档集以当前实现为准。`docs/design/` 中保留产品和设计背景；发生冲突时，以根目录手册、当前代码、配置与迁移为准。

## 从哪里开始

| 读者 | 文档 |
| --- | --- |
| 新开发者 | [根目录说明](../readme.md)、[目标架构](design/02-target-architecture.md)、[API](API.md) |
| 配置维护者 | [配置手册](CONFIGURATION.md) |
| 部署人员 | [部署手册](DEPLOYMENT.md)、[部署设计](design/07-deployment-operations.md) |
| 值班与排障 | [运维手册](OPERATIONS.md) |
| 项目负责人 | [交付路线图](design/08-delivery-roadmap.md)、[自动化验收报告](reports/2026-08-20-full-project-acceptance.md) |

## 设计文档

1. [产品范围](design/01-product-scope.md)
2. [目标架构与数据流](design/02-target-architecture.md)
3. [查询契约与路由](design/03-query-contracts-and-routing.md)
4. [安全与治理](design/04-security-governance.md)
5. [执行控制面](design/05-execution-control-plane.md)
6. [结果、状态与可靠性](design/06-results-state-reliability.md)
7. [部署与运维设计](design/07-deployment-operations.md)
8. [交付状态与路线图](design/08-delivery-roadmap.md)

## 当前证据边界

确定性本地验收已覆盖认证、可信租户/请求人隔离、策略、元数据、SQL 风控、Preview、Export、取消、签名下载、审计、结果清理、恢复，以及 Docker/Kustomize 静态契约。Task 9 自动化已交付；Live E2E 入口具有非生产门禁，但本轮未执行。

以下仍为 `external_blocked`：真实 PostgreSQL 多副本锁与 `SKIP LOCKED`、Kubernetes/Flink Operator 调和、CNI NetworkPolicy、RWX 跨 Pod 语义、Ingress/TLS、外部 Secret 控制器、镜像仓库拉取、容器漏洞扫描和真实查询全链路。文档不会把这些静态或模拟证据升级为生产验收。
