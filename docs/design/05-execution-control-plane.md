# 执行控制面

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
