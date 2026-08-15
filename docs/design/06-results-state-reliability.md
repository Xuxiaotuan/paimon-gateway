# 06 结果、状态与可靠性

## 数据模型最小集合

| 表 | 关键字段 | 目的 |
|---|---|---|
| query_job | query_id, attempt, status, intent, requester, policy_snapshot, cr_name | 查询生命周期与幂等控制 |
| query_result | query_id, attempt, format, path, size_bytes, expires_at, checksum | 结果资产管理 |
| query_audit | query_id, event_type, actor, payload, created_at | 追溯决策和行为 |
| table_policy | resource scope, permissions, limits, version | 版本化风险与权限规则 |

## 状态变更规则

- 只有 Gateway 的状态转换器可以修改 `query_job.status`；回调与 Watcher 只提交事件。
- `FINISHED`、`FAILED`、`CANCELLED`、`TIMEOUT` 是终态；终态事件不得回退。
- 同一 `queryId` 的重复提交返回原任务；重试创建新的 `attempt`，不能复用旧结果路径。
- 结果只在 Job 成功、大小/格式校验通过且写入 checksum 后标记可下载。

## 失败恢复

| 故障 | 处理 |
|---|---|
| Gateway 在创建 CR 后崩溃 | 定时 reconciler 用标签 `queryId/attempt` 反查 CR 并补齐状态 |
| QueryRunner 回调丢失 | Watcher 读取 Flink 终态；定时扫描超时任务 |
| 回调重复或乱序 | 使用 `queryId + attempt + terminal event` 幂等写入 |
| 对象存储写入失败 | 保持 FAILED；不创建下载记录；清理孤儿前缀 |
| 任务超时 | 标记 TIMEOUT，删除 CR，异步清理结果前缀 |

## 结果访问

Preview 结果通过 Gateway 读取并再次授权；Export 下载链接有效期应短于结果保留期。默认保留 7 天只是产品策略，必须在租户策略中可覆盖。

