# 结果、状态与可靠性

## 持久化事实

Flyway V1–V11 创建/演进以下事实源：`query_job`、状态转换事件、结果和撤销、策略版本、查询审计、提交 claim、dispatch/cancel outbox、运行态元数据请求，以及 reconciliation schedule/lease。完整版本表见 [部署手册](../DEPLOYMENT.md)。

Gateway 的 JDBC 状态机是任务状态唯一写入口。callback `(queryId, attempt, eventId)`、提交幂等键和审计 source identity 均有数据库约束；终态不回退。Task 列表按当前 tenant/requester 查询，不返回 `RUNTIME_METADATA` 内部任务。

## 结果契约

```text
file:///results/<server-derived-tenant>/<queryId>/<attempt>/data.json
file:///results/<server-derived-tenant>/<queryId>/<attempt>/data.csv
file:///results/<server-derived-tenant>/<queryId>/<attempt>/data.parquet
```

Gateway 只接受与签发目录和 intent/format 精确匹配的普通文件，记录 size、SHA-256、URI、过期时间。Preview/运行态元数据是 JSON；Export 是 CSV/Parquet。Gateway 与所有 Flink Pod 必须把同一 RWX PVC 挂载到 `/results`。

下载授权绑定 query/attempt/expiry，默认最多 5 分钟，并受结果自身过期和撤销限制。下载还经过 JWT 安全链。当前没有对象存储签名或 7 天保留策略。

## 失败恢复

| 故障 | 当前处理 |
| --- | --- |
| 提交 DB 成功、创建 CR 前崩溃 | durable dispatch outbox 启动/定时重试 |
| callback 丢失 | V11 claim/lease 定时读取 Flink CR 终态 |
| callback 终态但 RUNNING 丢失 | 同事务补齐 `SUBMITTED → RUNNING → terminal` |
| callback 重复/乱序 | event 幂等；终态重放不应用、回退拒绝 |
| 取消清理部分失败 | `CANCEL_PENDING` 持久化并重试 |
| 结果缺失/路径错误/过期 | 不可下载，返回 410；运行态结果异常返回 502 |

真实 PostgreSQL 多副本 lease、Flink Operator 时序和 RWX 语义仍为 `external_blocked`。

## 清理限制

取消路径会撤销结果并清理精确任务目录，状态机允许终态进入 `CLEANED`。当前没有扫描所有过期结果文件的通用定时清理器；部署前需要补充容量告警和受控保留清理，不能依靠下载过期自动释放磁盘。
