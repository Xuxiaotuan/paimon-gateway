# 查询契约与路由

完整 HTTP 字段和错误见 [API 契约](../API.md)。

## 用户请求

`POST /api/queries` 必须带 Bearer JWT 和 `Idempotency-Key`，body 包含 `intent, catalog, schema, sql, exportFormat`。用户 intent 只有 `PREVIEW`、`EXPORT`；`RUNTIME_METADATA` 由固定元数据接口在服务端创建。

Gateway 公共策略仍只接受单条只读语句。Pekko 首版进一步收窄为单表 `SELECT`，支持投影、`WHERE` 和 `LIMIT`；Preview 自动补充或收紧 `LIMIT`，最大 1,000。策略可以分别允许 Preview/Export，并要求指定分区键谓词。

## SQL 支持矩阵

| SQL/intent | Pekko PREVIEW | Flink PREVIEW | Flink EXPORT/运行态元数据 |
| --- | --- | --- | --- |
| 单表 `SELECT *` / 列投影 | 支持 | 支持 | 支持 |
| `WHERE` 比较、NULL、布尔组合、受支持字面量 `IN` | 支持；不可下推部分精确 residual | 支持 | 支持 |
| `LIMIT` | 支持，强制不超过 1,000 | 支持 | 支持 |
| `JOIN`、子查询、CTE、集合运算 | 规划期 `UNSUPPORTED_SQL`，打开 split 前拒绝 | 由 Flink 能力/策略决定 | 由 Flink 能力/策略决定 |
| 聚合、`DISTINCT`、`GROUP BY`、窗口 | 不支持 | 由 Flink 能力/策略决定 | 由 Flink 能力/策略决定 |
| `ORDER BY` | 不支持 | 由 Flink 能力/策略决定 | 由 Flink 能力/策略决定 |
| 写操作 | 所有后端均由 Gateway 拒绝 | 拒绝 | 拒绝 |
| CSV/Parquet EXPORT | 不支持，必须 Flink | 不适用 | 支持 |

## 路由

| 请求 | 执行路径 | 产物 |
| --- | --- | --- |
| Catalog/Schema/Table | Gateway 同步调用 Gravitino 并按数据库策略过滤 | HTTP JSON |
| Paimon runtime kind | Gateway 缓存；未命中创建 `RUNTIME_METADATA` | Session Job，`data.json` |
| Preview | `preview-backend=pekko` 且 `pekko.enabled=true` 时调用内部 8091；配置为 `flink` 时创建 Session Job | 最多 1,000 行 `data.json` |
| Export | 独立 `FlinkDeployment` Application Job | `data.csv` 或 `data.parquet` |

Gateway 返回 `202 {queryId}` 后，前端有界轮询 `/api/queries/{queryId}/status`；HTTP 请求线程不等待 Flink 完成。结果路径、CR 名、Job Token 和批准 SQL 都由服务端产生。

Flyway V12 在每个 attempt 上持久化 `execution_backend=FLINK|PEKKO`。提交时选择一次，取消、清理和恢复都按持久值委派；后续修改 `preview-backend` 不会把已提交 attempt 切到另一后端。V13 为 PEKKO 增加 DB-time owner lease；`pekko.enabled` 独立决定历史 PEKKO backend/recovery 是否可用，不能用来静默遗弃活动任务。`EXPORT` 与 `RUNTIME_METADATA` 始终选择 FLINK。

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
