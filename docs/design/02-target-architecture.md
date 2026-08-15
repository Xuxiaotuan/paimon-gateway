# 02 目标架构

## MVP 部署单元

```mermaid
flowchart LR
  FE[Web / API Client] --> GW[Gateway API\n模块化单体]
  GW --> GR[Gravitino]
  GW --> DB[(PostgreSQL)]
  GW --> RC[(Redis)]
  GW --> K8S[Kubernetes API]
  K8S --> OP[Flink K8s Operator]
  OP --> FS[Flink Session Cluster\nPreview / runtime metadata]
  OP --> FA[Flink Application Cluster\nExport]
  FS --> QR[QueryRunner]
  FA --> QR
  QR --> PM[Paimon Catalog / Tables]
  PM --> OS[(S3 / MinIO / OSS / HDFS)]
  QR --> OS
```

## 为什么不从 11 个 Maven 模块开始

原方案的 11 个模块能表达职责，但在没有任何可运行代码、接口和测试的阶段，会引入过多构建、版本和跨模块发布成本。MVP 先采用以下结构：

```text
gateway-api/                    Spring Boot 模块化单体
  auth/ metadata/ policy/ sql/ job/ result/ flink/ audit/
query-runner/                   独立纯 Java Flink fat jar
infra/                          Kubernetes、镜像和本地开发配置
web/                            Vue 前端（在后端 API 稳定后开始）
```

仅在某个边界出现独立发布、独立伸缩或独立权限模型时，再拆为 Maven 模块或服务。

## 责任边界

| 组件 | 负责 | 不负责 |
|---|---|---|
| Gateway | 身份、授权、SQL 风控、路由、任务、审计、结果访问 | 执行用户 SQL |
| Gravitino | Catalog 注册、静态元数据、Catalog 配置源 | 执行运行态系统表 SQL |
| QueryRunner | 加载批准配置、执行单条受控 SQL、写结果、回调 | 用户认证与策略判断 |
| Flink Operator | 创建、观察、删除 Flink CR | 业务任务状态与审计 |
| PostgreSQL | Query Job、策略、审计和结果元数据 | 大型结果集 |
| 对象存储 | SQL 输入、结果文件、错误摘要 | 对外直接匿名访问 |

## 关键约束

- 客户端只传 SQL、目标 Catalog/Schema 和查询意图；不得传仓库路径、存储端点或密钥。
- QueryRunner 只执行 Gateway 生成并校验后的单条 SQL，且只从 Gravitino 获取允许的 Catalog 属性。
- 所有对象存储路径由 Gateway 按 `tenant/queryId/attempt` 生成；下载通过短期签名 URL 或 Gateway 代理授权。
