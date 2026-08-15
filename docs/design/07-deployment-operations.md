# 07 部署与可观测性

## 环境依赖

- Kubernetes、Flink Kubernetes Operator、常驻 Flink Session Cluster。
- Gravitino、PostgreSQL、Redis、兼容 S3 的对象存储。
- 三个镜像：Gateway API、QueryRunner/Flink、Web（Web 在 API 稳定后部署）。

## 配置分层

| 配置类别 | 存储位置 | 示例 |
|---|---|---|
| 非敏感运行参数 | ConfigMap / 环境变量 | 超时、并发、镜像、命名空间 |
| 凭据 | Secret 或外部密钥系统 | 数据库、对象存储、内部回调密钥 |
| Catalog 属性 | Gravitino | warehouse、Catalog 类型与连接配置 |
| 策略 | PostgreSQL | 表权限、分区规则、结果保留期 |

## 最低可观测性

1. 日志携带 `queryId`、`attempt`、`tenantId`、Flink CR 名称。
2. 指标至少包括：提交/拒绝/成功/失败数量、各状态耗时、队列长度、Flink 作业数、结果字节数、清理失败数。
3. 告警至少包括：任务超时激增、回调失败、CR 长时间未终态、对象存储写失败、配额耗尽和清理积压。

## 上线门槛

- 命名空间、ServiceAccount、RBAC 最小权限已验证。
- Gateway 无对象存储匿名公开权限；QueryRunner 只拥有指定结果前缀的写权限。
- 执行一次 Preview、一次 Export、一次取消、一次回调丢失恢复的端到端演练。

