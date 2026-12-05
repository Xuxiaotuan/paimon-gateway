# 安全、策略与审计

## 身份与授权顺序

```text
bootstrap 登录 → HS256 JWT 验签 → 服务端 tenant/requester → SQL AST → 数据库表策略 → 提交与审计
```

JWT 有效期 1 小时，Secret 至少 32 UTF-8 字节。当前 bootstrap 只有单一配置身份，不是完整 IAM。请求体/Header 不能覆盖 tenant/requester；查询列表、详情、结果按 tenant + requester 隔离，策略和审计按 tenant 隔离。

## 当前策略模型

| 字段 | 作用 |
| --- | --- |
| `qualifiedTable` | 精确 `catalog.schema.table`，无通配 |
| `previewAllowed` | 是否允许 Preview |
| `exportAllowed` | 是否允许 Export |
| `requiresPartitionPredicate` | 是否要求分区谓词 |
| `partitionKeys` | 可满足要求的分区键 |
| `version` | `If-Match` 乐观并发版本 |

策略以 append-only 版本保存，删除写 tombstone。当前没有列脱敏、行级过滤、并发/字节配额、审批流或可配置结果保留期；不能把这些当作已实现能力。

## 审计

事件类型为 `QUERY_REJECTED, QUERY_SUBMITTED, QUERY_CALLBACK, QUERY_DOWNLOAD, QUERY_CANCELLED`。字段见 [API](../API.md)。SQL 只保存 SHA-256 和最长 256 字符规范化摘要；不返回策略快照、CR 名、结果 URI、Token 或凭据。

## 内部边界

Web/Ingress 不暴露 `/internal/**`。Runner descriptor 使用 `X-Job-Token`，callback body 携带同一作用域 Token。Token 绑定 query/attempt、默认 24 小时且最大 7 天；它出现在 Flink CR args，因此 CR read 是敏感权限。Gateway Role 无 Secret read 和 wildcard。

结果下载同时需要 JWT 和短时签名 token；Gateway 再校验 requester、过期/撤销、固定路径和普通文件。签名 URL 不是公开对象存储地址。
