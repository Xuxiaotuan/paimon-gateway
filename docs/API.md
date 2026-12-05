# API 契约

默认基址为 Gateway `http://localhost:8080`。除登录和内部 Runner 接口外，`/api/**` 需要：

```http
Authorization: Bearer <access-token>
```

JWT 由 Gateway 验签后产生可信 `tenantId/requesterId`。调用方不能通过请求体、查询参数或 Header 指定另一个租户或请求人。Web Nginx 只代理 `/api/**`，明确拒绝 `/internal/**`。

## 通用状态和错误

大多数 Controller 直接返回业务 JSON；静态元数据接口使用 `{ "code": 200, "message": "success", "data": ... }` 包装。错误统一为：

```json
{"code":"BAD_REQUEST","message":"Request is invalid"}
```

| HTTP | code | 含义 |
| --- | --- | --- |
| 400 | `BAD_REQUEST` | 请求、SQL、kind、attempt 或 limit 非法 |
| 401 | `UNAUTHORIZED` | 缺少/无效/过期 JWT，或内部 Job Token 无效 |
| 403 | `FORBIDDEN` | 已认证但策略或资源访问被拒绝 |
| 404 | `NOT_FOUND` | 资源不存在，或不属于当前 requester 的任务不可见 |
| 409 | `CONFLICT` | 幂等键冲突、非法状态转换、策略版本冲突或终态取消 |
| 410 | `GONE` | 结果过期、撤销、已清理或不可用 |
| 500 | `INTERNAL_ERROR` | 未分类服务错误；响应不包含堆栈、SQL、Token 或凭据 |

## 认证

### `POST /api/auth/login`

请求：

```json
{"username":"operator","password":"..."}
```

成功返回 200：

```json
{"accessToken":"...","tokenType":"Bearer","expiresIn":3600}
```

当前实现只有一个通过外部配置注入的 bootstrap 身份，不是完整用户目录。Token 为 HS256，固定有效期 1 小时。

### `GET /api/auth/me`

返回当前可信身份：

```json
{"tenantId":"tenant-a","requesterId":"operator-1"}
```

## 元数据

### 静态元数据

- `GET /api/metadata/catalogs`
- `GET /api/metadata/{catalog}/schemas`
- `GET /api/metadata/{catalog}/{schema}/tables`

返回对象分别是 `{"name":"..."}` 的列表，并按当前租户已启用的表策略过滤。没有允许 Preview 或 Export 的表策略时列表为空。

### Paimon 运行态元数据

`GET /api/metadata/{catalog}/{schema}/{table}/runtime/{kind}`

`kind` 只能是小写 `snapshots | schemas | options | partitions | files`。缓存命中返回 200：

```json
{
  "status":"READY",
  "kind":"snapshots",
  "data":{"columns":[],"rows":[]},
  "cachedAt":"2026-08-20T00:00:00Z",
  "expiresAt":"2026-08-20T00:00:45Z"
}
```

未命中返回 202，创建服务端专用 `RUNTIME_METADATA` 任务：

```json
{"status":"PENDING","kind":"snapshots","queryId":"00000000-0000-0000-0000-000000000000"}
```

客户端应有界轮询同一路径。`files` 每次最多 100 行且不缓存；其他 kind 最多 1,000 行。运行态结果缺失或损坏返回 502。

## 查询

### `POST /api/queries`

必需 Header：

```http
Idempotency-Key: client-generated-stable-key
```

请求：

```json
{
  "intent":"PREVIEW",
  "catalog":"lakehouse",
  "schema":"sales",
  "sql":"SELECT * FROM orders LIMIT 100",
  "exportFormat":"CSV"
}
```

用户 intent 只能是 `PREVIEW` 或 `EXPORT`；`RUNTIME_METADATA` 仅供服务端。SQL 只允许单条 `SELECT`、`SHOW` 或 `DESCRIBE`，拒绝注释拼接、多语句和写操作。Preview 被服务端重写/限制为最多 1,000 行，客户端参数不能扩大上限。Export 格式为 `CSV` 或 `PARQUET`，空值按 Runner 默认 `CSV` 处理。

当 `gateway.execution.preview-backend=pekko` 且 `pekko.enabled=true` 时，新 PREVIEW 的执行子集为单表 `SELECT` + 投影 + `WHERE` + `LIMIT`。`JOIN`、聚合、`DISTINCT`、排序、子查询、CTE、集合运算、窗口和写操作不支持；规划期失败且不会打开 Paimon split。`preview-backend` 只影响新 attempt，已有 PEKKO 仍按持久化后端处理。EXPORT 仍必须使用 Flink，不会路由到 Pekko。公共请求/状态/取消/下载字段不暴露内部后端。

策略必须允许 intent；启用 `requiresPartitionPredicate` 时 SQL 必须包含规定分区键约束。Gateway 保存服务端批准 SQL 和策略快照，但查询列表/详情不返回 SQL、快照、CR 名、结果 URI、Job Token 或 Catalog 凭据。

成功返回 202：

```json
{"queryId":"00000000-0000-0000-0000-000000000000"}
```

同一租户、requester、intent 和 `Idempotency-Key` 的同请求重放复用任务；键相同而负载不同返回 409。

### 查询列表、详情和状态

- `GET /api/queries?limit=100`：默认 100，范围 1–500，按更新时间倒序，只显示当前 requester 的非运行态元数据任务。
- `GET /api/queries/{queryId}?attempt=0`
- `GET /api/queries/{queryId}/status?attempt=0`

列表/详情字段：

```json
{
  "queryId":"...",
  "attempt":0,
  "status":"RUNNING",
  "intent":"PREVIEW",
  "catalog":"lakehouse",
  "schema":"sales",
  "exportFormat":"CSV",
  "createdAt":"...",
  "updatedAt":"...",
  "terminal":false,
  "downloadable":false,
  "failureCode":null
}
```

状态接口只包含 `queryId, attempt, status, updatedAt, terminal, downloadable, failureCode`。状态集合为：

`CREATED → ANALYZING → SUBMITTED → RUNNING → FINISHED|FAILED|CANCELLED|TIMEOUT`，另有 `REJECTED` 和清理终态 `CLEANED`。终态不会回退；失败摘要只使用受控 `failureCode`，不透传 Runner 异常。

### 取消

`POST /api/queries/{queryId}/cancel?attempt=0`

接受后返回 202 空响应。终态不可取消并返回 409。取消先持久化 `CANCELLED` 和待清理动作，再按已持久化后端删除 Flink 资源或中断 Pekko HTTP/DELETE，撤销结果并清理文件；部分失败由后台恢复重试。

### 下载

1. `GET /api/queries/{queryId}/download?attempt=0` 返回短时签名授权：

   ```json
   {"downloadUrl":"https://gateway.example/api/query-results/download?token=...","expiresAt":"..."}
   ```

2. 保持 Bearer JWT，访问 `GET /api/query-results/download?token=...` 获取附件。

授权有效期不超过 `result-access.lifetime` 和结果记录自身过期时间。签名绑定 query/attempt/expiry；结果必须属于当前 requester、未撤销、未过期且仍是固定结果目录中的普通文件。不要记录或转发签名 URL。

## 策略

- `GET /api/policies`
- `PUT /api/policies/{catalog}/{schema}/{table}`
- `DELETE /api/policies/{catalog}/{schema}/{table}`

PUT/DELETE 必须带数字 `If-Match`。首次创建使用 `If-Match: 0`；更新或删除使用当前 `version`。版本不匹配返回 409。

PUT 请求：

```json
{
  "previewAllowed":true,
  "exportAllowed":false,
  "requiresPartitionPredicate":true,
  "partitionKeys":["dt"]
}
```

返回 `qualifiedTable, previewAllowed, exportAllowed, requiresPartitionPredicate, partitionKeys, version`。删除写入新版本 tombstone，不修改历史版本。

## 审计

`GET /api/audit?eventType=&queryId=&limit=100`

`eventType` 可选：`QUERY_REJECTED | QUERY_SUBMITTED | QUERY_CALLBACK | QUERY_DOWNLOAD | QUERY_CANCELLED`；`limit` 必须为正，服务端最多返回 500。响应字段：

`auditId, tenantId, requesterId, eventType, queryId, attempt, sqlSha256, sqlSummary, detail, createdAt`。

SQL 审计只保存 SHA-256 与最长 256 字符的规范化摘要，不应视为完整 SQL 归档。查询按当前 JWT 租户隔离。

## 内部 Pekko Query Server API

这些端点只允许 Gateway 经内部网络访问；不得经 Web、Ingress 或公网暴露。健康端点例外，不要求 token，但仍只能位于内部网络。

- `GET /health/live`
- `GET /health/ready`
- `POST /internal/v1/queries`，Header `Authorization: Bearer <service-token>`
- `DELETE /internal/v1/queries/{queryId}/attempts/{attempt}`，同一 Bearer token

POST body 协议版本固定为 `"2"`（端点路径仍为 `/internal/v1/queries`），内部 attempt 从 1 开始；Gateway 公共/持久化 attempt 仍从 0 开始。v2 的 `limits` 必须携带 `maxRows`、`timeoutMillis`、`maxSplits`、`parallelism` 和 `maxResultBytes`。PQS 在编码响应时执行行数、超时和结果字节限制，成功返回 chunked JSON：

```json
{"columns":["id","name"],"types":["INT NOT NULL","STRING"],"rows":[[2,"beta"]],"truncated":false}
```

稳定错误 code：`INVALID_REQUEST | INVALID_SQL | UNSUPPORTED_SQL | TABLE_NOT_FOUND | SNAPSHOT_NOT_FOUND | UNSUPPORTED_TYPE | SCAN_LIMIT_EXCEEDED | TIMEOUT | OVERLOADED | CATALOG_UNAVAILABLE | INTERNAL_EXECUTION_ERROR`。错误包含安全 message 与 correlationId；不返回 SQL、路径、凭据或堆栈。取消成功返回 200，保持幂等。

## 内部 Runner API

这些接口不得经 Web、Ingress 或公网暴露：

- `GET /internal/query-jobs/{queryId}/attempts/{attempt}/runtime-descriptor`，Header `X-Job-Token`。
- `POST /internal/query-events`，body 含 `queryId, attempt, eventId, status, jobToken`，FINISHED 另含 `resultPath, resultFormat`。

callback status 只接受 `RUNNING | FINISHED | FAILED`。Job Token 为 HMAC、版本化、绑定 query/attempt 并带过期时间；默认 24 小时。callback 以 `(queryId, attempt, eventId)` 幂等，合法终态重放返回 `{"applied":false}` 而不倒退状态。
