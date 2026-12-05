# 结果、状态与可靠性

## 持久化事实

Flyway V1–V13 创建/演进以下事实源：`query_job`、状态转换事件、结果和撤销、策略版本、查询审计、提交 claim、dispatch/cancel outbox、运行态元数据请求、reconciliation schedule/lease，以及 attempt 的 `execution_backend`、`execution_owner` 和 `execution_lease_until`。完整版本表见 [部署手册](../DEPLOYMENT.md)。

Gateway 的 JDBC 状态机是任务状态唯一写入口。callback `(queryId, attempt, eventId)`、提交幂等键和审计 source identity 均有数据库约束；终态不回退。Task 列表按当前 tenant/requester 查询，不返回 `RUNTIME_METADATA` 内部任务。

## 结果契约

```text
file:///results/<server-derived-tenant>/<queryId>/<attempt>/data.json
file:///results/<server-derived-tenant>/<queryId>/<attempt>/data.csv
file:///results/<server-derived-tenant>/<queryId>/<attempt>/data.parquet
```

Gateway 只接受与签发目录和 intent/format 精确匹配的普通文件，记录 size、SHA-256、URI、过期时间。Preview/运行态元数据是 JSON；Export 是 CSV/Parquet。Gateway 与 Flink Pod 必须把同一 RWX PVC 挂载到 `/results`；Pekko Query Server 明确不能挂载结果卷，只读 warehouse。Pekko 响应先写唯一 `CREATE_NEW + NOFOLLOW_LINKS` part，流式校验 JSON 和大小并 force，再通过同文件系统 atomic move 发布 `data.json`；已有结果由一个 Gateway 自有的 `CREATE_NEW` reservation 保护，永不覆盖。

发布器在 provider 支持时使用 `SecureDirectoryStream` 的 descriptor-relative 创建、移动和删除；macOS/JDK 17 等不支持的 provider 使用完整确定性父目录链的规范化 real path、`BasicFileAttributes.fileKey` 和 `NOFOLLOW_LINKS` 重验。在 part open、每个 channel 写块、force、atomic move 和 cleanup 的前后均重验目录与目标身份，写入始终走已经打开的 `FileChannel`。身份无法证明时失败且不发 FINISHED；cleanup 宁可留下随机 `.part`，也不通过已替换路径删除。纯 JDK fallback 仍无法彻底排除同 UID 攻击者在两次检查之间 rename 已打开目录的竞态，因此部署把结果根设为 Gateway 独占并落实 UID/权限隔离，不能把此实现描述为完全消除 TOCTOU。

下载授权绑定 query/attempt/expiry，默认最多 5 分钟，并受结果自身过期和撤销限制。下载还经过 JWT 安全链。当前没有对象存储签名或 7 天保留策略。

## 失败恢复

| 故障 | 当前处理 |
| --- | --- |
| 提交 DB 成功、创建 CR 前崩溃 | durable dispatch outbox 启动/定时重试 |
| callback 丢失 | V11 claim/lease 定时读取 Flink CR 终态 |
| Pekko 服务重启/连接中断 | Gateway 记录 FAILED，删除 part，不产生可下载结果 |
| Gateway 重启遗留 Pekko attempt | V13 周期恢复只处理 DB-time lease 已过期且 owner 非空的活动 work；ownerless 不自动认领 |
| callback 终态但 RUNNING 丢失 | 同事务补齐 `SUBMITTED → RUNNING → terminal` |
| callback 重复/乱序 | event 幂等；终态重放不应用、回退拒绝 |
| 取消清理部分失败 | `CANCEL_PENDING` 持久化并重试 |
| 结果缺失/路径错误/过期 | 不可下载，返回 410；运行态结果异常返回 502 |

PEKKO 的 `execution_owner + execution_lease_until` 是 fencing token。续租和过期比较以数据库时间为准；scheduler 暂停、进程失速或数据库不可用可使当前 worker 安全失主，续租 CAS 失败后旧 worker 不能再发布结果。V13 不把 ownerless 活动 PEKKO 当作 orphan；`pekko.enabled=false` 时若仍有活动 PEKKO，Gateway 必须 fail-fast。

升级必须按实际 schema 分流：没有 `execution_owner` 列时，所有活动 PEKKO 都属于 V12 ownerless，查询不得引用缺失列，并必须由仍兼容 V12 的控制面排空到 0 后才迁移；列存在时才运行 V13 ownerless 查询，最终 Gateway 对非空结果 fail-fast。已经迁移却遗留 ownerless 时，只能回滚到已验证兼容当前 schema 的控制面并经审批排空，或恢复备份/使用专门迁移工具；手工 `UPDATE` 状态、owner 或 lease 会破坏状态机和 fencing，明确禁止。

真实 PostgreSQL 多副本 lease、Flink Operator 时序和 RWX 语义仍为 `external_blocked`。

macOS/JDK 17 的默认 provider 没有 `SecureDirectoryStream`。`NOFOLLOW_LINKS`/`fileKey` 重验可检测大多数目录替换，但不能消除同 UID 恶意 rename 的剩余竞态。因此结果根归 Gateway 专用 UID 所有，Pekko Pod 不挂载，其他不受信工作负载不得以 UID 10001 访问该卷；这一部署约束不能由单元测试升级为完全的文件系统隔离证明。

## 清理限制

取消路径会撤销结果并清理精确任务目录，状态机允许终态进入 `CLEANED`。当前没有扫描所有过期结果文件的通用定时清理器；部署前需要补充容量告警和受控保留清理，不能依靠下载过期自动释放磁盘。
