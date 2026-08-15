# 03 查询契约与路由

## 统一请求模型

```json
{
  "catalog": "paimon_prod",
  "schema": "dwd",
  "sql": "SELECT order_id, amount FROM orders WHERE dt = '2026-08-15' LIMIT 100",
  "intent": "PREVIEW"
}
```

`intent` 只允许 `METADATA`、`RUNTIME_METADATA`、`PREVIEW`、`EXPORT`。服务端根据规则可拒绝或将 Preview 升级为 Export；客户端不能强制指定 Flink 集群类型。

## 路由表

| 意图 | 前置条件 | 执行器 | 产物 |
|---|---|---|---|
| METADATA | 授权通过 | Gravitino REST | 同步 JSON |
| RUNTIME_METADATA | 仅允许固定系统表模板 | Session Job 或直连只读元数据适配器 | 缓存 JSON |
| PREVIEW | 只读、单语句、满足 LIMIT/分区/配额 | Session Job | 最多 100 行 JSON |
| EXPORT | 只读、授权通过、容量与并发许可 | Application Job | CSV/Parquet 文件 |

## SQL 准入规则

1. 解析 AST 后只允许 `SELECT`、`SHOW`、`DESCRIBE`；拒绝多语句与所有写操作。
2. Catalog、Schema、Table 必须来自解析结果，并按用户/租户策略逐一授权。
3. Preview 自动添加 `LIMIT 100`；用户值最大为 1,000；大表 `SELECT *` 最大为 100。
4. 标记为需要分区过滤的表，必须命中允许的分区键；无法静态判定时拒绝或要求 Export 审批。
5. Preview 最多两表 JOIN、五个 GROUP BY 字段；禁止策略标记的高基数字段聚合。

## 请求到结果的状态机

```mermaid
stateDiagram-v2
  [*] --> CREATED
  CREATED --> ANALYZING
  ANALYZING --> REJECTED
  ANALYZING --> SUBMITTED
  SUBMITTED --> RUNNING
  RUNNING --> FINISHED
  RUNNING --> FAILED
  RUNNING --> CANCELLED
  RUNNING --> TIMEOUT
  FINISHED --> CLEANED
  FAILED --> CLEANED
  CANCELLED --> CLEANED
  TIMEOUT --> CLEANED
```

HTTP `POST /queries` 在 `SUBMITTED` 前返回 `202 Accepted` 与 `queryId`；前端通过 `GET /queries/{queryId}` 轮询或订阅状态。不要在 HTTP 请求线程中等待 Flink 完成。

