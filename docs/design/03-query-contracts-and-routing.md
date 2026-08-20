# 查询契约与路由

完整 HTTP 字段和错误见 [API 契约](../API.md)。

## 用户请求

`POST /api/queries` 必须带 Bearer JWT 和 `Idempotency-Key`，body 包含 `intent, catalog, schema, sql, exportFormat`。用户 intent 只有 `PREVIEW`、`EXPORT`；`RUNTIME_METADATA` 由固定元数据接口在服务端创建。

SQL 只允许单条 `SELECT`、`SHOW`、`DESCRIBE`。Preview 自动补充或收紧 `LIMIT`，最大 1,000；策略可以分别允许 Preview/Export，并要求指定分区键谓词。当前实现没有并发配额、Export bytes 配额、JOIN 数或 GROUP BY 字段数限制，不应在文档中承诺。

## 路由

| 请求 | 执行路径 | 产物 |
| --- | --- | --- |
| Catalog/Schema/Table | Gateway 同步调用 Gravitino 并按数据库策略过滤 | HTTP JSON |
| Paimon runtime kind | Gateway 缓存；未命中创建 `RUNTIME_METADATA` | Session Job，`data.json` |
| Preview | `FlinkSessionJob` 引用 `paimon-query-session` | 最多 1,000 行 `data.json` |
| Export | 独立 `FlinkDeployment` Application Job | `data.csv` 或 `data.parquet` |

Gateway 返回 `202 {queryId}` 后，前端有界轮询 `/api/queries/{queryId}/status`；HTTP 请求线程不等待 Flink 完成。结果路径、CR 名、Job Token 和批准 SQL 都由服务端产生。

## 状态机

```mermaid
stateDiagram-v2
  [*] --> CREATED
  CREATED --> ANALYZING
  ANALYZING --> REJECTED
  ANALYZING --> SUBMITTED
  SUBMITTED --> RUNNING
  SUBMITTED --> CANCELLED
  RUNNING --> FINISHED
  RUNNING --> FAILED
  RUNNING --> CANCELLED
  RUNNING --> TIMEOUT
  FINISHED --> CLEANED
  FAILED --> CLEANED
  CANCELLED --> CLEANED
  TIMEOUT --> CLEANED
```

取消认领可以在 Flink dispatch 前将 `SUBMITTED` 原子变为 `CANCELLED`。终态不得回退；callback 使用 `(queryId, attempt, eventId)` 幂等。
