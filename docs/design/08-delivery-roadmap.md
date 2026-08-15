# 08 分阶段交付路线图

## Slice 0：本地契约与骨架

交付模块化单体工程、数据库迁移、Query Job 状态机、OpenAPI 契约和 SQL 风控单元测试。此阶段不依赖真实 Flink。

**验收：** 可以提交、拒绝、查询和取消模拟任务；所有状态转换与权限拒绝有自动化测试。

## Slice 1：可信元数据

接入 Gravitino，完成授权范围内的 Catalog/Schema/Table 浏览及缓存失效。Catalog 配置只从 Gravitino 读取。

**验收：** 未授权资源不可见；Catalog 变更后缓存可定向失效。

## Slice 2：Preview 垂直链路

部署 Session Cluster，创建 QueryRunner，完成受限 Preview：SQL 文件、FlinkSessionJob、JSON 结果、回调和清理。

**验收：** 一个受限 SELECT 在 30 秒内得到结果；无 LIMIT 被改写；越权/无分区查询被拒绝。

## Slice 3：Export 垂直链路

实现 Application Job、CSV/Parquet 结果、取消、结果保留与签名下载。

**验收：** 导出不阻塞 HTTP；超时/取消可回收 CR 与对象；过期结果不可下载。

## Slice 4：运营闭环与前端

完成审计、指标、告警、任务页、元数据页和 SQL 工作台。Dashboard 只在有稳定运营数据后开发。

**验收：** 管理员可定位一次查询从提交到对象结果的完整事件链。

