# 05 执行控制面

## 两类作业

| 类型 | Session Job | Application Job |
|---|---|---|
| 用途 | Preview、固定系统表查询 | Export |
| 集群 | 常驻共享 Session Cluster | 每任务独立集群 |
| 超时 | 默认 30 秒 | 默认 30 分钟 |
| 结果 | JSON，严格行数限制 | CSV/Parquet，对象存储落盘 |
| 清理 | 完成后删除 FlinkSessionJob | 完成/超时后删除 FlinkDeployment |

## QueryRunner 契约

输入为 `queryId`、`attempt`、服务端生成 SQL 路径、结果路径、结果格式和受信任的 Gateway/Gravitino 地址。它的顺序固定：

1. 获取短期 Job Token 并读取已批准的任务描述。
2. 从 Gravitino 读取 Catalog 属性并注册 Paimon Catalog。
3. 校验任务描述中的目标 Catalog/Schema 与 SQL AST 的资源一致。
4. 执行一条 SQL：Preview 用有界收集写 JSON；Export 用 `INSERT INTO` 文件系统 sink 写产物。
5. 以 `queryId + attempt` 回调终态；重复回调不得覆盖已成功的更高 attempt。

## 修正原设计中的执行风险

- `TableEnvironment.executeSql()` 返回 `TableResult`，不是 `Table`；Preview 和 Export 必须采用不同 API 路径。
- 系统表 API 不应在 Web 请求内循环等待 60 秒。缓存未命中时创建任务并异步返回，前端再读取状态；高频只读元数据后续可替换为 Paimon Java API 适配器。
- `$files` 不应依赖无排序保证的 `OFFSET` 作稳定分页；MVP 只提供有上限的采样/摘要，后续基于可排序键或专门索引提供分页。

## 资源与取消

Gateway 创建 CR 前预占租户配额；CR Watcher 将 Flink 状态映射到任务状态。取消操作必须同时标记“取消请求中”、删除 CR，并以 Watcher 或超时兜底确认最终状态。

