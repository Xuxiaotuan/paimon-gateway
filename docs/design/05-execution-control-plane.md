# 执行控制面

## 后端路由

| 后端 | 用途 | 调度/协议 | 结果发布者 |
| --- | --- | --- | --- |
| Pekko | 可选 PREVIEW | Gateway 异步调用内部 `/internal/v1/queries`，Bearer service token | Gateway，完整 EOF 后原子发布 `data.json` |
| Flink Session | PREVIEW 回滚路径、固定运行态元数据 | `FlinkSessionJob` | QueryRunner |
| Flink Application | EXPORT | 每任务 `FlinkDeployment` | QueryRunner |

Gateway 在数据库中持久化每个 attempt 的后端。`gateway.execution.preview-backend` 只为新 PREVIEW 选择并持久化该值；`pekko.enabled` 独立控制 PEKKO backend、取消、续租和恢复是否可用。Pekko 返回 200 headers 后记录 RUNNING，body 完整复制和 JSON 校验成功后才记录 FINISHED；传输、解析、超限、超时和服务重启均失败关闭，不发布半成品。

## 两类 Flink 资源

| 类型 | 用途 | CR | 结果 |
| --- | --- | --- | --- |
| Session Job | Preview、固定运行态元数据 | `FlinkSessionJob`，引用 `paimon-query-session` | JSON |
| Application Job | Export | 每任务 `FlinkDeployment` | CSV/Parquet |

Gateway 从配置读取 namespace、Runner image/JAR、SessionDeployment、ServiceAccount、RWX claim 和恢复批次。动态资源带 queryId/attempt 和稳定 runtime label；Kubernetes API 的 CR status 是 Runner 运行健康与丢失 callback 恢复来源。

## QueryRunner 契约

Runner 的固定顺序：

1. 用启动 Job Token 回调 `RUNNING`；
2. 用 `X-Job-Token` 获取 runtime descriptor；
3. 从 Gravitino 获取 Catalog properties，补充 `type=paimon` 后注册 Flink Catalog；
4. 在指定 Catalog/Schema 执行服务端批准 SQL；
5. Preview/运行态元数据写 `data.json`，Export 写 `data.csv` 或 `data.parquet`；
6. 回调 `FINISHED` 和结果元数据，异常回调 `FAILED`。

Runner 不从用户请求直接接受 SQL、Catalog credentials、结果路径或 callback URL。Preview/运行态结果由 `TableResult` 有界写出；Export writer 生成文件后再发布。

## 取消和恢复

取消先持久化终态及 outbox，再删除 CR、撤销结果和清理文件。Gateway 启动/定时恢复 pending dispatch/cancel；状态恢复用 V11 lease 有界读取 `SUBMITTED|RUNNING` CR，只有类型、名称、label 和 attempt 匹配的真实终态才会写回。CR 缺失、非终态或临时读取失败不会伪造失败。

当前没有用户配额预占、Watcher 流式订阅或自动超时扫描器；实现使用 callback 加定时 CR reconciliation。

Pekko 取消使用 `DELETE /internal/v1/queries/{queryId}/attempts/{wireAttempt}`，与 POST 使用相同的一基 wire attempt，Gateway 持久化 attempt 仍从 0 开始。取消先占有持久化终态并撤销下载，再中断本地 HTTP/复制、调用远端 DELETE、删除 `.part` 和精确任务目录；重复取消保持幂等。查询服务重启会断开活动流，Gateway 将 attempt 置为 FAILED 且不发布部分结果。

V13 为活动 PEKKO attempt 保存 `execution_owner` 和按数据库时间计算的 `execution_lease_until`。这对字段是 fencing token：worker 只有在 ownership 条件更新仍成功时才能继续；scheduler 暂停或数据库不可用可导致安全失主。周期恢复只认领 lease 已过期且 owner 非空的工作，ownerless 活动记录不自动恢复。回滚第一阶段必须保持 `pekko.enabled=true` 让历史 PEKKO 收敛；活动数归零后才可禁用。禁用但仍有活动 PEKKO 时 Gateway 启动失败。

查询服务提供不鉴权的 `/health/live` 与 `/health/ready`；执行与取消端点必须精确匹配一个 `Authorization: Bearer <service-token>`。默认容量为 4 个活动查询、每查询 4 个 split reader、最多 256 splits、1,000 行、30 秒、64 KiB 请求 envelope；Gateway 另限制结果为 2 MiB。
