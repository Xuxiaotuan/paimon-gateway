# Paimon Gateway 设计文档索引

本目录是对根目录 [readme.md](../readme.md) 原始 MVP 方案的优化版。原文保留，作为需求来源；以下文档定义后续实现应遵循的架构与验收边界。

## 阅读顺序

1. [01 产品边界与成功标准](design/01-product-scope.md)
2. [02 目标架构](design/02-target-architecture.md)
3. [03 查询契约与路由](design/03-query-contracts-and-routing.md)
4. [04 安全、权限与审计](design/04-security-governance.md)
5. [05 执行控制面](design/05-execution-control-plane.md)
6. [06 结果、状态与可靠性](design/06-results-state-reliability.md)
7. [07 部署与可观测性](design/07-deployment-operations.md)
8. [08 分阶段交付路线图](design/08-delivery-roadmap.md)
9. [MVP 实施计划](superpowers/plans/2026-08-15-paimon-gateway-mvp.md)
10. [全项目收尾实施计划](superpowers/plans/2026-08-20-project-completion.md)

## 优化结论

- MVP 采用 **模块化单体 Gateway + 独立 QueryRunner**，不在起步阶段创建 11 个 Maven 模块。
- 元数据、预览和导出统一建模为异步 Query Job；HTTP 只负责提交与读取状态，不在请求线程内轮询 Flink。
- Gravitino 是 Catalog 配置与静态元数据的唯一控制面；QueryRunner 每次从其读取已批准的 Catalog 配置，不允许客户端传入 warehouse 或存储凭据。
- Preview 是受限的交互式能力；Export 是异步产物能力。两者的资源配额、超时、结果保留和审计均不同。
