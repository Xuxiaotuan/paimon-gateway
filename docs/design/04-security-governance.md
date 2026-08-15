# 04 安全、权限与审计

## 授权顺序

```text
认证 → 租户解析 → SQL AST 解析 → 表级授权 → 风险规则 → 配额预占 → 创建任务
```

授权必须发生在 SQL 执行前；QueryRunner 不信任客户端或前端传入的任何资源位置。

## 最小策略模型

| 策略字段 | 作用 |
|---|---|
| tenant_id / principal_id | 定义策略主体 |
| catalog / schema / table | 精确资源范围，不支持未显式授权的通配访问 |
| allow_preview / allow_export | 区分交互查询和导出权限 |
| required_partition_keys | 大表查询所需的分区字段 |
| max_preview_rows / max_export_bytes | 限制结果规模 |
| max_concurrent_preview / max_concurrent_export | 限制并发 |
| retention_hours | 控制结果保存期 |

## 必须记录的审计字段

`queryId`、请求人、租户、请求时间、SQL 摘要（hash + 脱敏文本）、解析出的表、决策（允许/拒绝）、规则命中、路由、Flink CR 名称、状态变更、结果路径、下载行为和失败摘要。

## 关键防护

- 标识符通过白名单校验并统一引用；不得直接拼接未校验的 Catalog、Schema、Table。
- Catalog 属性与回调地址由服务端配置，不接受请求参数覆盖。
- 回调使用内部网络、短期 Job Token 和 `queryId + attempt` 幂等键；禁止匿名回调。
- 结果文件不公开桶访问；下载时重新检查用户/租户授权。
- 敏感列在元数据和结果层分别处理：元数据可见不等于查询可见。

